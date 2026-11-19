// Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
// or more contributor license agreements. Licensed under the Elastic License 2.0;
// you may not use this file except in compliance with the Elastic License 2.0.

package cpulimit

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQuotaKindName(t *testing.T) {
	cases := map[QuotaKind]string{QuotaUnknown: "unknown", QuotaNone: "none", QuotaSet: "set"}
	for kind, want := range cases {
		require.Equal(t, want, kind.Name())
	}
}

func TestQuotaMismatchErr(t *testing.T) {
	cases := []struct {
		name    string
		quota   Quota
		target  float64
		wantErr string
	}{
		{name: "no quota", quota: Quota{Kind: QuotaNone}, target: 0.05, wantErr: "no CPU quota is set, expected 0.05 CPUs"},
		{name: "unknown quota", quota: Quota{}, target: 4, wantErr: "no CPU quota is set, expected 4 CPUs"},
		{name: "matching quota", quota: Quota{Kind: QuotaSet, CPUs: 4.016}, target: 4},
		{name: "quota outside the tolerance", quota: Quota{Kind: QuotaSet, CPUs: 2}, target: 1.6, wantErr: "the CPU quota is 2 CPUs, expected 1.6 CPUs"},
		{name: "difference at the third decimal", quota: Quota{Kind: QuotaSet, CPUs: 0.051}, target: 0.05, wantErr: "the CPU quota is 0.051 CPUs, expected 0.05 CPUs"},
		{name: "NaN quota", quota: Quota{Kind: QuotaSet, CPUs: math.NaN()}, target: 4, wantErr: "the CPU quota is NaN CPUs, expected 4 CPUs"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.quota.mismatchErr(tc.target)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
		})
	}
}
