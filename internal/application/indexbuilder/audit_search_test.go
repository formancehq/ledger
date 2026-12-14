package indexbuilder

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestRegisteredAuditSearchBackfillsThroughSharedCursor(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.ConfigureAuditSearch(1)
	b.readStore.SetAuditProjectionState(false)
	ctx := t.Context()

	commit := func(sequence uint64) {
		t.Helper()
		batch := b.pebbleStore.OpenWriteSession()
		require.NoError(t, appendAuditedTestLogs(batch, []*commonpb.Log{{Sequence: sequence}}))
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(sequence).PutUint32(0).Build()
		require.NoError(t, batch.SetProto(key, &auditpb.AuditItem{LogSequence: sequence}))
		require.NoError(t, state.SetAppliedIndex(batch, sequence))
		require.NoError(t, batch.Commit())
	}

	commit(1)
	watermark, err := b.processLogs(ctx, 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(1), watermark)
	require.Equal(t, uint64(1), searchCertificate(t, b.readStore))

	batch := b.pebbleStore.OpenWriteSession()
	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE)
	_, err = b.attrs.Index.Set(batch, indexes.KeyFor("", id).Bytes(), &commonpb.Index{
		Id: id, CreatedAt: &commonpb.Timestamp{Data: 42}, ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	commit(2)

	watermark, err = b.processLogs(ctx, watermark, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), watermark)
	assertAuditCursorProgress(t, b, 2, 2)
	require.Zero(t, searchCertificate(t, b.readStore))
	_, err = b.processLogs(ctx, watermark, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), searchCertificate(t, b.readStore))
	after, err := b.readStore.AuditSeqsByUint64Range(readstore.AuditFieldLogSeq, 2, 2)
	require.NoError(t, err)
	require.Equal(t, []uint64{2}, after)
}

// A field dropped from the live store can still be required by the frozen
// registry. Its failure must not publish the checkpoint or stall business.
func TestFrozenAuditFieldFailureLeavesCheckpointUnavailableAndAdvancesBusiness(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.ConfigureAuditSearch(1)
	b.readStore.SetAuditProjectionState(false)

	const checkpointID, horizon = 43, 33
	seedQueryCheckpointState(t, b, checkpointID, horizon, false)
	field := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE)
	key := indexes.KeyFor("", field).Bytes()
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, appendAuditedTestLogs(batch, []*commonpb.Log{createCheckpointLog(1, checkpointID, horizon)}))
	_, err := b.attrs.Index.Set(batch, key, &commonpb.Index{
		Id: field, CreatedAt: &commonpb.Timestamp{Data: 42}, ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	item := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(1).PutUint32(0).Build()
	require.NoError(t, batch.SetBytes(item, []byte{0x80}))
	require.NoError(t, state.SetAppliedIndex(batch, horizon))
	require.NoError(t, batch.Commit())
	_, err = b.pebbleStore.CreateQueryCheckpoint(checkpointID)
	require.NoError(t, err)

	batch = b.pebbleStore.OpenWriteSession()
	require.NoError(t, b.attrs.Index.Delete(batch, key))
	require.NoError(t, appendAuditedTestLogs(batch, []*commonpb.Log{{
		Sequence: 2,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{Name: "after"},
		}},
	}}))
	require.NoError(t, state.SetAppliedIndex(batch, horizon+1))
	require.NoError(t, batch.Commit())

	cursor, err := b.processLogs(t.Context(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)
	assertAuditCursorProgress(t, b, 2, 2, "after")
	require.Zero(t, b.pendingCheckpointLog)
	dir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	require.False(t, dal.CheckpointDirReady(dir))
	require.NoDirExists(t, dir+".tmp")
}

func searchCertificate(t *testing.T, store *readstore.Store) uint64 {
	t.Helper()
	horizon, err := store.ReadAuditRaftProgress()
	require.NoError(t, err)

	return horizon
}

func TestFrozenAuditBackfillYieldsBeforeDrainingHistory(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.ConfigureAuditSearch(1)
	b.readStore.SetAuditProjectionState(false)

	const checkpointID, horizon = 43, 33
	seedQueryCheckpointState(t, b, checkpointID, horizon, false)
	field := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE)
	key := indexes.KeyFor("", field).Bytes()
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, appendAuditedTestLogs(batch, []*commonpb.Log{
		{Sequence: 1}, {Sequence: 2}, createCheckpointLog(3, checkpointID, horizon),
	}))
	_, err := b.attrs.Index.Set(batch, key, &commonpb.Index{
		Id: field, CreatedAt: &commonpb.Timestamp{Data: 42}, ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	for seq := uint64(1); seq <= 3; seq++ {
		item := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(seq).PutUint32(0).Build()
		require.NoError(t, batch.SetProto(item, &auditpb.AuditItem{LogSequence: seq}))
	}
	require.NoError(t, state.SetAppliedIndex(batch, horizon))
	require.NoError(t, batch.Commit())
	_, err = b.pebbleStore.CreateQueryCheckpoint(checkpointID)
	require.NoError(t, err)

	batch = b.pebbleStore.OpenWriteSession()
	require.NoError(t, b.attrs.Index.Delete(batch, key))
	require.NoError(t, appendAuditedTestLogs(batch, []*commonpb.Log{{
		Sequence: 4,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{Name: "after"},
		}},
	}}))
	require.NoError(t, state.SetAppliedIndex(batch, horizon+1))
	require.NoError(t, batch.Commit())

	cursor, err := b.processLogs(t.Context(), 0, time.Time{})
	require.NoError(t, err)
	require.EqualValues(t, 4, cursor)
	assertAuditCursorProgress(t, b, 4, 4, "after")
	require.Zero(t, b.pendingCheckpointLog)
	dir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	require.False(t, dal.CheckpointDirReady(dir))
	require.NoDirExists(t, dir+".tmp")
}
