package indexbuilder

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestBackfillConsumesWholeAuditEntryOrRetriesIt(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	task := &backfillTask{ledger: "ledger", bbKey: []byte("audit-backfill")}
	effects := &auditpb.AuditEffects{Logs: []*commonpb.Log{{}, {}}}
	session := b.pebbleStore.OpenWriteSession()
	for i, log := range effects.GetLogs() {
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(uint64(i + 1)).Build()
		require.NoError(t, session.SetProtoDeterministic(key, log))
	}
	key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(1).Build()
	require.NoError(t, session.SetProtoDeterministic(key, &auditpb.AuditRecord{
		Entry: &auditpb.AuditEntry{Sequence: 1, Timestamp: &commonpb.Timestamp{}, Outcome: &auditpb.AuditEntry_Success{
			Success: &auditpb.AuditSuccess{MinLogSequence: 1, MaxLogSequence: 2},
		}},
		EffectsHash: effects.Digest(),
	}))
	require.NoError(t, session.Commit())

	handle, err := b.pebbleStore.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()

	var seen []uint64
	err = b.replayBackfillAudit(t.Context(), handle, make(chan struct{}), task, time.Now().Add(time.Second),
		func(_ []byte, coords auditpb.LogCoordinates, _ map[domain.AccountAssetKey]struct{}) error {
			seen = append(seen, coords.Sequence)
			if coords.Sequence == 2 {
				return errors.New("stop mid-entry")
			}

			return nil
		})
	require.ErrorContains(t, err, "stop mid-entry")
	require.Equal(t, []uint64{1, 2}, seen)
	_, _, ok := b.readStore.ReadBackfillProgress(task.bbKey)
	require.False(t, ok)
	require.Zero(t, task.auditSequence)
	require.Zero(t, task.cursor)

	seen = nil
	require.NoError(t, b.replayBackfillAudit(t.Context(), handle, make(chan struct{}), task, time.Now().Add(time.Second),
		func(_ []byte, coords auditpb.LogCoordinates, _ map[domain.AccountAssetKey]struct{}) error {
			seen = append(seen, coords.Sequence)

			return nil
		}))
	require.Equal(t, []uint64{1, 2}, seen)
	logSeq, auditSeq, ok := b.readStore.ReadBackfillProgress(task.bbKey)
	require.True(t, ok)
	require.EqualValues(t, 2, logSeq)
	require.EqualValues(t, 1, auditSeq)
}
