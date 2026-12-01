// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License 2.0;
// you may not use this file except in compliance with the Elastic License 2.0.

package cpulimit

import (
	"errors"

	"github.com/elastic/elastic-agent/pkg/core/logger"
	"github.com/elastic/elastic-agent/pkg/limits"
)

// noReason is the Reason shown for an UnsupportedError with an empty Reason.
const noReason = "no reason given"

// passStep names the step of a pass that failed.
type passStep string

const (
	stepCPUs    passStep = "cpus"
	stepInspect passStep = "inspect"
	stepApply   passStep = "apply"
	stepVerify  passStep = "verify"
	stepRemove  passStep = "remove"
)

// passResult is what one pass found for the limit requested when the pass started. A pass is one round of backend
// calls that checks and fixes the quota, or removes it.
type passResult struct {
	// logicalCPUs is the last logical CPU count that was read, or 0 when none was read.
	logicalCPUs int
	// activeQuota and effectiveQuota are unknown when the pass did not read them.
	activeQuota    Quota
	effectiveQuota Quota
	// err is an unexpected failure, or an UnsupportedError.
	err error
	// step is the step that failed, or empty when err is nil.
	step passStep
	// fix is set when this pass fixed the quota.
	fix *quotaFix
}

// quotaFix describes a wrong quota that a pass fixed.
type quotaFix struct {
	// mismatchErr says what was wrong with the quota before the fix.
	mismatchErr error
	// applyErr is an Apply error after which the quota was right anyway.
	applyErr error
}

// failed reports whether the pass ended with an unexpected failure.
func (p passResult) failed() bool {
	return p.err != nil && p.unsupported() == nil
}

// unsupported returns the UnsupportedError of the pass, or nil.
func (p passResult) unsupported() *UnsupportedError {
	return asUnsupported(p.err)
}

// matches reports whether the pass ended with no error and with the quota that req asks for.
func (p passResult) matches(req limits.CPULimit) bool {
	return p.err == nil && p.activeQuota.mismatchErr(targetCPUs(req, p.logicalCPUs)) == nil
}

// logChange logs what the pass found for req, compared with prev, the result recorded before it. A repeated failure
// of the same step is a debug message. An unsupported host, a match and a recovery are logged only when they are new.
// A fix is logged only after an Apply error.
func (p passResult) logChange(log *logger.Logger, req limits.CPULimit, prev passResult) {
	unsupported := p.unsupported()
	if unsupported != nil {
		prevUnsupported := prev.unsupported()
		if prevUnsupported == nil || prevUnsupported.Reason != unsupported.Reason {
			log.Infow("CPU limit enforcement is not supported on this host",
				"reason", unsupported.Reason, "error.message", p.err.Error())
		}
		return
	}
	if p.err != nil {
		action := "Failed to enforce the CPU limit"
		if !req.Enabled() {
			action = "Failed to remove the CPU quota"
		}
		if !prev.failed() || prev.step != p.step {
			log.Warnw(action+", will retry", "error.message", p.err.Error())
		} else {
			log.Debugw(action+" again, will retry", "error.message", p.err.Error())
		}
		return
	}
	if !req.Enabled() {
		return
	}
	fields := []any{
		"percent", req.Percent(), "logical_cpus", p.logicalCPUs, "target_cpus", targetCPUs(req, p.logicalCPUs),
	}
	switch {
	case p.fix != nil:
		if p.fix.applyErr != nil {
			log.Warnw("The CPU quota is as expected although the change failed", "error.message", p.fix.applyErr.Error())
			log.Infow("Set the CPU quota to match the requested CPU limit", append(fields, "mismatch", p.fix.mismatchErr.Error())...)
		}
	case !prev.failed() && !prev.matches(req):
		log.Infow("The CPU quota matches the requested CPU limit", fields...)
	}
	if prev.failed() {
		log.Info("CPU limit enforcement recovered")
	}
}

// asUnsupported returns the UnsupportedError in err, or nil. A nil *UnsupportedError is a failure, not an unsupported
// host. An empty Reason becomes noReason.
func asUnsupported(err error) *UnsupportedError {
	var unsupported *UnsupportedError
	if !errors.As(err, &unsupported) || unsupported == nil {
		return nil
	}
	if unsupported.Reason == "" {
		return &UnsupportedError{Reason: noReason}
	}
	return unsupported
}
