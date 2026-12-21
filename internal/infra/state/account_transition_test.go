package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestAccountTransitionDrainingAndTransientRetouch(t *testing.T) {
	t.Parallel()
	funded := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10)}
	balanced := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(10)}
	before := ephemeralVolume{value: funded, persisted: true}

	// A pre-existing funded row retains its draining exemption on conversion.
	converted := resolveOrderVolume(before, funded, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT)
	require.Equal(t, volumeKept, converted.disposition)
	require.True(t, converted.after.transientExempt)
	require.Equal(t, ephemeralVolume{value: funded, persisted: true}, before, "resolution does not mutate prior state")

	drained := resolveOrderVolume(converted.after, balanced, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT)
	require.Equal(t, volumePurged, drained.disposition)
	require.False(t, drained.after.persisted)
	require.False(t, drained.after.transientExempt)
	require.Nil(t, drained.after.value)

	// Refunding the removed cell starts transient overlay activity, not a row.
	refunded := resolveOrderVolume(drained.after, funded, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT)
	require.Equal(t, volumeTransient, refunded.disposition)
	require.False(t, refunded.after.persisted)
	require.False(t, refunded.after.transientExempt)
	require.Equal(t, funded, refunded.after.value)
}

func TestAccountTransitionZeroBalancePersistence(t *testing.T) {
	t.Parallel()
	zero := &raftcmdpb.VolumePair{}
	normal := resolveOrderVolume(ephemeralVolume{}, zero, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL)
	require.Equal(t, volumeKept, normal.disposition)
	require.True(t, normal.after.persisted)
	require.Same(t, zero, normal.after.value)

	ephemeral := resolveOrderVolume(normal.after, zero, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)
	require.Equal(t, volumePurged, ephemeral.disposition)
	require.False(t, ephemeral.after.persisted)
	require.Nil(t, ephemeral.after.value)
}

func TestAccountTransitionClosureRequiresAllLogicalCellsSettled(t *testing.T) {
	t.Parallel()
	row := &commonpb.AccountIncarnation{Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, VolumeCount: 2, LiveVolumeCount: 1}
	original := row.CloneVT()
	closed, err := resolveIncarnationTransition(row, incarnationVolumeDelta{rows: -1, live: -1}, 0)
	require.NoError(t, err)
	require.Equal(t, incarnationTransition{rows: 1, live: 0, closes: true}, closed, "retained zero rows do not prevent closure")

	pending, err := resolveIncarnationTransition(row, incarnationVolumeDelta{rows: -1, live: -1}, 1)
	require.NoError(t, err)
	require.Equal(t, incarnationTransition{rows: 1, live: 0}, pending, "unpersisted transient activity delays closure")
	require.Equal(t, original, row)

	_, err = resolveIncarnationTransition(row, incarnationVolumeDelta{rows: -3}, 0)
	require.EqualError(t, err, "account incarnation volume count underflow")
	_, err = resolveIncarnationTransition(row, incarnationVolumeDelta{live: -2}, 0)
	require.ErrorIs(t, err, accounttype.ErrLiveCellCountUnderflow)
	require.Equal(t, original, row, "failed resolution leaves the incarnation untouched")
}
