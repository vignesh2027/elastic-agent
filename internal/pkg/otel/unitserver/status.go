// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License 2.0;
// you may not use this file except in compliance with the Elastic License 2.0.

package unitserver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/elastic/elastic-agent-client/v7/pkg/client"
	"github.com/elastic/elastic-agent/pkg/component/runtime"
)

const (
	// defaultCheckinPeriod is how often receivers must check in, the same as
	// beat processes.
	defaultCheckinPeriod = 30 * time.Second
	// maxCheckinMisses is how many check-ins a receiver can miss before its
	// component fails, the same as for beat processes.
	maxCheckinMisses = 3
)

// StatusChanged returns a channel that receives when ApplyStatus changes what it
// applies to component states. That happens at most once per check-in period.
func (s *Server) StatusChanged() <-chan struct{} {
	return s.statusChanged
}

// ApplyStatus updates the component states reported by the collector with what
// the server knows about their receivers. A receiver that doesn't check in
// doesn't get its units, and nothing in its collector status shows that. As the
// runtime manager does for beat processes, a component whose receiver missed a
// check-in is degraded, and one whose receiver missed maxCheckinMisses check-ins
// fails, with all its units. States of other components are left as they are.
func (s *Server) ApplyStatus(states []runtime.ComponentComponentState) {
	s.mx.Lock()
	defer s.mx.Unlock()
	for i, state := range states {
		cu, ok := s.components[state.Component.ID]
		if !ok || cu.missedCheckins == 0 {
			continue
		}
		states[i].State = missedCheckinsState(state, cu.missedCheckins, s.reportedStartErr)
	}
}

func missedCheckinsState(compState runtime.ComponentComponentState, missed int, startErr error) runtime.ComponentState {
	state := compState.State
	if state.State == client.UnitStateStopping || state.State == client.UnitStateStopped {
		return state
	}

	checkins := "1 check-in"
	if missed > 1 {
		checkins = fmt.Sprintf("%d check-ins", missed)
	}
	reason := ""
	if startErr != nil {
		reason = fmt.Sprintf(", as the agent failed to start serving its units: %v", startErr)
	}

	if missed < maxCheckinMisses {
		// As for beat processes, only the component is degraded, as its units may
		// still be running.
		if state.State == client.UnitStateStarting || state.State == client.UnitStateConfiguring || state.State == client.UnitStateHealthy {
			state.State = client.UnitStateDegraded
			state.Message = fmt.Sprintf("Degraded: the receiver missed %s%s", checkins, reason)
		}
		return state
	}

	// The receiver doesn't get unit changes, so none of its units is known to
	// be running as expected.
	message := fmt.Sprintf("Failed: the receiver missed %s%s", checkins, reason)
	state.State = client.UnitStateFailed
	state.Message = message
	state.Units = make(map[runtime.ComponentUnitKey]runtime.ComponentUnitState, len(compState.Component.Units))
	for _, unit := range compState.Component.Units {
		key := runtime.ComponentUnitKey{UnitID: unit.ID, UnitType: unit.Type}
		state.Units[key] = runtime.ComponentUnitState{State: client.UnitStateFailed, Message: message}
	}
	return state
}

// checkReceivers runs once per check-in period until ctx is done. As the runtime
// manager does for beat processes, it restarts the server if it isn't serving,
// and updates the missed check-ins of the receivers.
func (s *Server) checkReceivers(ctx context.Context) {
	t := time.NewTicker(s.checkinPeriod)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}

		s.mx.Lock()
		serving := s.serving
		s.mx.Unlock()
		if !serving {
			if err := s.serve(ctx); err != nil {
				s.logger.Errorf("Failed to start the unit server, will retry: %v", err)
			}
		}

		if s.updateStatus() {
			select {
			case s.statusChanged <- struct{}{}:
			default:
				// a change is already pending
			}
		}
	}
}

// updateStatus updates the missed check-ins of each receiver, and the start
// error, which ApplyStatus reports, and returns whether any of them changed.
func (s *Server) updateStatus() bool {
	s.mx.Lock()
	defer s.mx.Unlock()
	changed := false
	now := time.Now()
	for _, cu := range s.components {
		last := cu.lastCheckin
		if last.IsZero() {
			last = cu.added
		}
		missed := min(int(now.Sub(last)/s.checkinPeriod), maxCheckinMisses)
		if missed != cu.missedCheckins {
			cu.missedCheckins = missed
			changed = true
		}
	}
	if !sameError(s.startErr, s.reportedStartErr) {
		s.reportedStartErr = s.startErr
		changed = true
	}
	return changed
}

func sameError(a, b error) bool {
	if a == nil || b == nil {
		return errors.Is(a, b)
	}
	return a.Error() == b.Error()
}
