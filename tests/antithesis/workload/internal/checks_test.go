package internal

import (
	"testing"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/sdktest"
)

const volumeConsistent = "reported balance and volumes should be consistent"

// Each encoding passes the wire format but fails canonical validation.
func malformedUint() *commonpb.BigUint { return &commonpb.BigUint{Magnitude: []byte{0, 1}} }

func malformedSigned() *commonpb.SignedBigInt { return &commonpb.SignedBigInt{Negative: true} }

func healthyVolumesWithBalance() *commonpb.VolumesWithBalance {
	return &commonpb.VolumesWithBalance{
		Input:   commonpb.MustBigUintFromDecimal("10"),
		Output:  commonpb.MustBigUintFromDecimal("3"),
		Balance: commonpb.MustSignedBigIntFromDecimal("7"),
	}
}

func requireForbiddenObservation(t *testing.T, events []sdktest.Event, message string, details map[string]any) sdktest.Event {
	t.Helper()
	event := sdktest.Find(t, events, message)
	require.Equal(t, "Unreachable", event.DisplayType)
	require.False(t, event.MustHit)
	require.False(t, event.Condition)
	for key, want := range details {
		require.Equal(t, want, event.Details[key], "detail %q", key)
	}

	return event
}

func TestCheckAccountVolumesSDK(t *testing.T) {
	if !assert.Enabled {
		t.Skip("requires enable_antithesis_sdk for SDK emission")
	}
	t.Parallel()
	const (
		missing = "account volume entry has missing required fields"
		input   = "account volume input is invalid"
		output  = "account volume output is invalid"
		balance = "account volume balance is invalid"
	)
	failures := []string{missing, input, output, balance}
	for _, tc := range []struct {
		name    string
		volumes func() *commonpb.VolumesWithBalance
		failure string
	}{
		{name: "healthy", volumes: healthyVolumesWithBalance},
		{name: "absent_volumes", volumes: func() *commonpb.VolumesWithBalance { return nil }, failure: missing},
		{name: "absent_balance", volumes: func() *commonpb.VolumesWithBalance {
			v := healthyVolumesWithBalance()
			v.Balance = nil

			return v
		}, failure: missing},
		{name: "invalid_input", volumes: func() *commonpb.VolumesWithBalance {
			v := healthyVolumesWithBalance()
			v.Input = malformedUint()

			return v
		}, failure: input},
		{name: "invalid_output", volumes: func() *commonpb.VolumesWithBalance {
			v := healthyVolumesWithBalance()
			v.Output = malformedUint()

			return v
		}, failure: output},
		{name: "invalid_balance", volumes: func() *commonpb.VolumesWithBalance {
			v := healthyVolumesWithBalance()
			v.Balance = malformedSigned()

			return v
		}, failure: balance},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			events := sdktest.Capture(t, func() {
				CheckAccountVolumes([]*commonpb.AccountVolume{{
					Asset: "COIN", Color: "blue", Volumes: tc.volumes(),
				}}, Details{"ledger": "sdk-checks", "address": "users:1"})
			})
			if events == nil {
				return
			}
			for _, other := range failures {
				if other != tc.failure {
					sdktest.Absent(t, events, other)
				}
			}
			if tc.failure == "" {
				event := sdktest.Find(t, events, volumeConsistent)
				require.Equal(t, "Always", event.DisplayType)
				require.True(t, event.Condition)

				return
			}
			event := requireForbiddenObservation(t, events, tc.failure, map[string]any{
				"ledger": "sdk-checks", "address": "users:1", "asset": "COIN", "color": "blue",
			})
			if tc.failure != missing {
				require.NotEmpty(t, event.Details["error"])
			}
			sdktest.Absent(t, events, volumeConsistent)
		})
	}
}

func TestCheckPostCommitVolumesSDK(t *testing.T) {
	if !assert.Enabled {
		t.Skip("requires enable_antithesis_sdk for SDK emission")
	}
	t.Parallel()
	const (
		missing = "post-commit volume entry has missing required fields"
		input   = "post-commit volume input is invalid"
		output  = "post-commit volume output is invalid"
	)
	failures := []string{missing, input, output}
	healthy := func() *commonpb.Volumes {
		return &commonpb.Volumes{
			Input:  commonpb.MustBigUintFromDecimal("10"),
			Output: commonpb.MustBigUintFromDecimal("3"),
		}
	}
	for _, tc := range []struct {
		name    string
		volumes func() *commonpb.Volumes
		failure string
	}{
		{name: "healthy", volumes: healthy},
		{name: "absent_volumes", volumes: func() *commonpb.Volumes { return nil }, failure: missing},
		{name: "absent_output", volumes: func() *commonpb.Volumes {
			v := healthy()
			v.Output = nil

			return v
		}, failure: missing},
		{name: "invalid_input", volumes: func() *commonpb.Volumes {
			v := healthy()
			v.Input = malformedUint()

			return v
		}, failure: input},
		{name: "invalid_output", volumes: func() *commonpb.Volumes {
			v := healthy()
			v.Output = malformedUint()

			return v
		}, failure: output},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			events := sdktest.Capture(t, func() {
				CheckPostCommitVolumes(&commonpb.PostCommitVolumes{VolumesByAccount: map[string]*commonpb.VolumesByAssets{
					"users:1": {Volumes: []*commonpb.VolumeEntry{{Asset: "COIN", Color: "blue", Volumes: tc.volumes()}}},
				}}, Details{"ledger": "sdk-checks"})
			})
			if events == nil {
				return
			}
			for _, other := range failures {
				if other != tc.failure {
					sdktest.Absent(t, events, other)
				}
			}
			if tc.failure == "" {
				event := sdktest.Find(t, events, volumeConsistent)
				require.Equal(t, "Always", event.DisplayType)
				require.True(t, event.Condition)

				return
			}
			event := requireForbiddenObservation(t, events, tc.failure, map[string]any{
				"ledger": "sdk-checks", "account": "users:1", "asset": "COIN", "color": "blue",
			})
			if tc.failure != missing {
				require.NotEmpty(t, event.Details["error"])
			}
			sdktest.Absent(t, events, volumeConsistent)
		})
	}
}
