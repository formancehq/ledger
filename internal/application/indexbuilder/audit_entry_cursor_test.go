package indexbuilder

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// appendAuditedTestLogs accompanies synthetic logs with audit outcomes. Tests
// of multi-order proposals use real FSM commits instead of this helper.
func appendAuditedTestLogs(batch *dal.WriteSession, logs []*commonpb.Log) error {
	if err := state.AppendLogs(batch, logs); err != nil {
		return err
	}
	for _, log := range logs {
		sequence := log.GetSequence()
		date := log.GetPayload().GetApply().GetLog().GetDate()
		if date == nil {
			date = &commonpb.Timestamp{}
		}
		key := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(sequence).Build()
		effects := &auditpb.AuditEffectsPreimage{Logs: []*commonpb.Log{log.WithoutSequence()}}
		entry := &auditpb.AuditEntry{Sequence: sequence, Timestamp: date, OrderCount: 1, Outcome: &auditpb.AuditEntry_Success{
			Success: &auditpb.AuditSuccess{MinLogSequence: sequence, MaxLogSequence: sequence},
		}}
		entry.EffectsHash = effects.Digest()
		if err := batch.SetProto(key, entry); err != nil {
			return err
		}
		itemKey := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAuditItem).PutUint64(sequence).PutUint32(0).Build()
		if err := batch.SetProto(itemKey, &auditpb.AuditItem{LogSequence: sequence}); err != nil {
			return err
		}
	}

	return nil
}

func TestAuditEntryCursorCommitsWholeProjection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	machine := newAuditCursorMachine(t, b)

	apply := func(index uint64, orders ...*raftcmdpb.Order) *state.ApplyEntriesResult {
		t.Helper()
		proposal := &raftcmdpb.Proposal{
			Id:             index,
			Payload:        &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: orders}},
			Date:           &commonpb.Timestamp{Data: 1700000000 + index},
			CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterPolicy),
			ExecutionPlan:  &raftcmdpb.ExecutionPlan{},
		}
		for _, order := range orders {
			ledger := order.GetLedgerScoped()
			if ledger == nil {
				continue
			}
			id, _ := attributes.MakeKey(domain.LedgerKey{Name: ledger.GetLedger()}.Bytes())
			order.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{AdditionalAccesses: []byte{0b11 << len(proposal.GetExecutionPlan().GetAttributes())}}}
			for _, code := range []byte{dal.SubAttrLedger, dal.SubAttrBoundary} {
				proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, &raftcmdpb.AttributeCoverage{
					Id: &raftcmdpb.AttributeID{Id: id[:]}, AttrCode: uint32(code),
				})
			}
		}
		data, err := proto.Marshal(proposal)
		require.NoError(t, err)
		result, err := machine.ApplyEntries(ctx, b.pebbleStore, &raftpb.Entry{
			Index: &index, Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: data,
		})
		require.NoError(t, err)
		require.Len(t, result.Results, 1)

		return result
	}

	require.NoError(t, apply(1, auditCursorCreateLedger("first"), auditCursorCreateLedger("second")).Results[0].Error)
	require.Error(t, apply(2, auditCursorCreateLedger("first")).Results[0].Error)
	result := apply(3, auditCursorCreateLedger("included"), &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{
		SystemScoped: &raftcmdpb.SystemScopedOrder{Payload: &raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint{
			CreateQueryCheckpoint: &raftcmdpb.CreateQueryCheckpointOrder{},
		}},
	}})
	require.NoError(t, result.Results[0].Error)
	require.True(t, result.CheckpointRequired)
	require.NoError(t, apply(4, auditCursorCreateLedger("after")).Results[0].Error)
	require.Error(t, apply(5, auditCursorCreateLedger("first")).Results[0].Error)

	// Fail audit-key construction after the entry's business logs were staged.
	// Removing a log also fails closed without advancing either watermark.
	b.batchSize = 1
	b.auditBatchSize = 1
	itemKey := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAuditItem).PutUint64(1).PutUint32(1).Build()
	logKey := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryLog).PutUint64(1).Build()
	primary := b.pebbleStore.OpenWriteSession()
	handle, err := b.pebbleStore.NewReadHandle()
	require.NoError(t, err)
	raw, err := dal.GetValue(handle, logKey)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	require.NoError(t, primary.DeleteKey(logKey))
	require.NoError(t, primary.Commit())

	watermark, err := b.processLogs(ctx, 0, time.Time{})
	require.ErrorContains(t, err, "references missing log 1")
	require.ErrorIs(t, err, errHistoryReplayInvariant)
	require.Zero(t, watermark)
	assertAuditCursorProgress(t, b, 0, 0)

	primary = b.pebbleStore.OpenWriteSession()
	require.NoError(t, primary.SetBytes(logKey, raw))
	require.NoError(t, primary.SetProto(itemKey, &auditpb.AuditItem{SerializedOrder: []byte{0xff}, OrderIndex: 1}))
	require.NoError(t, primary.Commit())

	watermark, err = b.processLogs(ctx, 0, time.Time{})
	require.ErrorContains(t, err, "unmarshaling order for audit seq 1 item 1")
	require.Zero(t, watermark)
	assertAuditCursorProgress(t, b, 0, 0)
	_, exists := b.historyStateFor("first")
	require.False(t, exists, "cancelling the entry also rolls back the in-memory fold")
	before, err := b.readStore.AuditSeqsByString(readstore.AuditFieldLedger, "first")
	require.NoError(t, err)
	require.Empty(t, before)

	serialized, err := proto.Marshal(auditCursorCreateLedger("second"))
	require.NoError(t, err)
	primary = b.pebbleStore.OpenWriteSession()
	require.NoError(t, primary.SetProto(itemKey, &auditpb.AuditItem{
		SerializedOrder: serialized, OrderIndex: 1, LogSequence: 2,
	}))
	require.NoError(t, primary.Commit())

	expired := time.Unix(1, 0)
	watermark, err = b.processLogs(ctx, watermark, expired)
	require.NoError(t, err)
	assertAuditCursorProgress(t, b, 1, 2, "first", "second")
	after, err := b.readStore.AuditSeqsByString(readstore.AuditFieldLedger, "first")
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, after)
	watermark, err = b.processLogs(ctx, watermark, expired)
	require.NoError(t, err)
	assertAuditCursorProgress(t, b, 2, 2, "first", "second")

	dir := b.pebbleStore.QueryCheckpointReadIndexDir(result.QueryCheckpointID)
	watermark, err = b.processLogs(ctx, watermark, expired)
	require.NoError(t, err)
	assertAuditCursorProgress(t, b, 3, 4, "first", "included", "second")
	require.True(t, dal.CheckpointDirReady(dir))

	watermark, err = b.processLogs(ctx, watermark, expired)
	require.NoError(t, err)
	assertAuditCursorProgress(t, b, 4, 5, "after", "first", "included", "second")
	_, err = b.processLogs(ctx, watermark, expired)
	require.NoError(t, err)
	assertAuditCursorProgress(t, b, 5, 5, "after", "first", "included", "second")
	certified, err := b.readStore.ReadRaftProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(5), certified, "a trailing refusal can complete the fixed Raft target")
	frozen, err := readstore.OpenReadOnly(dir, noopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, frozen.Close()) })
	assertAuditCursorLedgers(t, frozen, "first", "included", "second")
}

func assertAuditCursorProgress(t *testing.T, b *Builder, audit, logs uint64, ledgers ...string) {
	t.Helper()
	snapshot := b.readStore.NewSnapshot()
	defer func() { require.NoError(t, snapshot.Close()) }()
	consumed, err := b.readStore.ReadBusinessAuditProgressFrom(snapshot)
	require.NoError(t, err)
	require.Equal(t, audit, consumed)
	require.Equal(t, logs, durableCursor(t, b))
	assertAuditCursorLedgers(t, b.readStore, ledgers...)
}

func assertAuditCursorLedgers(t *testing.T, store *readstore.Store, expected ...string) {
	t.Helper()
	snapshot := store.NewSnapshot()
	defer func() { require.NoError(t, snapshot.Close()) }()
	states, err := readstore.ReadAllLedgerHistoryStatesFrom(snapshot)
	require.NoError(t, err)
	names := make([]string, 0, len(states))
	for _, entry := range states {
		names = append(names, entry.LedgerName)
	}
	require.ElementsMatch(t, expected, names)
}

func auditCursorCreateLedger(name string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: name,
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
				CreateLedger: &raftcmdpb.CreateLedgerOrder{},
			},
		},
	}}
}

func newAuditCursorMachine(t *testing.T, b *Builder) *state.Machine {
	t.Helper()
	store := b.pebbleStore
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes(dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketAuditKey), []byte("0123456789abcdef0123456789abcdef")))
	require.NoError(t, batch.Commit())

	meters := noop.NewMeterProvider()
	c, err := cache.New(1000, meters.Meter("test"))
	require.NoError(t, err)
	registry := state.NewStateRegistry(c, b.attrs)
	machine, err := state.NewMachine(b.logger, registry, state.NewCacheSnapshotter(b.logger, registry, nil),
		store, dal.NewSentinelFactory(store, false), meters, keystore.NewKeyStore(), state.NewSharedState(),
		b.notifications, nil, "audit-cursor", 0,
		func(*raftpb.Entry, *dal.WriteSession) error { return nil })
	require.NoError(t, err)
	t.Cleanup(machine.Close)
	require.NoError(t, state.NewRecovery(machine, store).RecoverState())
	machine.State.UpdateClusterPolicy(&commonpb.ClusterPolicy{Revision: 1, QueryCheckpointLimit: 10})

	return machine
}

type auditLogIteratorFailure struct {
	dal.PebbleReader

	err error
}

func (r auditLogIteratorFailure) NewIter(*pebble.IterOptions) (*pebble.Iterator, error) {
	return nil, r.err
}

func TestReadCommittedAuditLogsPreservesRetryableErrors(t *testing.T) {
	t.Parallel()
	injected := errors.New("opening log iterator failed")
	reader := query.NewAuditLogReader(auditLogIteratorFailure{err: injected})
	record := &auditpb.AuditEntry{
		Sequence: 1,
		Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{
			MinLogSequence: 1,
			MaxLogSequence: 1,
		}},
	}

	_, err := readCommittedAuditLogs(t.Context(), reader, record)
	require.ErrorIs(t, err, injected)
	require.NotErrorIs(t, err, errHistoryReplayInvariant)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = readCommittedAuditLogs(ctx, reader, record)
	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, errHistoryReplayInvariant)
}
