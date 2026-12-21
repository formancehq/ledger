package indexbuilder

import (
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func balanceTransaction(input, output uint64, color string) *commonpb.Transaction {
	entries := func() *commonpb.VolumesByAssets {
		return &commonpb.VolumesByAssets{Volumes: []*commonpb.VolumeEntry{{Asset: "USD/2", Color: color, Volumes: &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(input), Output: commonpb.NewBigUintFromUint64(output)}}}}
	}

	return &commonpb.Transaction{Postings: []*commonpb.Posting{{Source: "alice", Destination: "bob", Asset: "USD/2", Color: color}}, PostCommitVolumes: &commonpb.PostCommitVolumes{VolumesByAccount: map[string]*commonpb.VolumesByAssets{"bob": entries(), "alice": entries()}}}
}

func TestBalanceProjectionTransitionsAndColors(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	cfg := newLedgerIndexConfig()
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	cfg.byCanonical[indexes.Canonical(id)] = &commonpb.Index{Id: id}
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {indexes.Canonical(id): {CurrentVersion: 1, HighWater: 1}}}
	for i, txn := range []*commonpb.Transaction{balanceTransaction(10, 0, ""), balanceTransaction(10, 10, ""), balanceTransaction(10, 15, ""), balanceTransaction(7, 0, "red")} {
		batch := b.seedActiveBatch(t)
		b.wb.SetEventSequence(uint64(i + 1))
		require.NoError(t, b.indexBalances(b.kb, cfg, "main", txn))
		require.NoError(t, batch.Commit())
		b.wb.Reset()
	}
	snap := b.readStore.NewSnapshot()
	defer func() { require.NoError(t, snap.Close()) }()
	for _, tc := range []struct {
		pin     uint64
		value   int64
		color   string
		matches bool
	}{{1, 10, "", true}, {2, 10, "", false}, {2, 0, "", true}, {3, -5, "", true}, {4, -5, "", true}, {3, 7, "red", false}, {4, 7, "red", true}} {
		prefix := readstore.BalanceIndexPrefixV(dal.NewKeyBuilder(), "main", "USD", 2, tc.color, 1)
		prefix = readstore.EncodeBalance(prefix, big.NewInt(tc.value))
		it, err := readstore.NewEventResolveIterator(snap, prefix, tc.pin)
		require.NoError(t, err)
		require.Equal(t, tc.matches, it.Next())
		if tc.matches {
			require.Contains(t, []string{"alice", "bob"}, string(it.Current()))
		}
		require.NoError(t, it.Err())
		it.Close()
	}
	batch := b.seedActiveBatch(t)
	require.NoError(t, b.deleteBalanceIndexes("main"))
	require.NoError(t, batch.Commit())
	b.wb.Reset()
	require.Empty(t, resolveMetadataEvents(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, ""), 1, readstore.EncodeBalance(nil, big.NewInt(-5))))
}

func TestBalanceInitialBuildHasOneOrderedWriter(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {canonical: {PendingVersion: 2, HighWater: 2}}}
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[canonical] = &commonpb.Index{Id: id}
	batch := b.seedActiveBatch(t)
	b.wb.SetEventSequence(5)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(100, 0, "")))
	require.True(t, b.wb.Empty(), "newer live data must not precede the historical replay")
	cfg.balanceReplay = true
	b.wb.SetEventSequence(1)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(10, 0, "")))
	b.wb.SetEventSequence(5)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(100, 0, "")))
	require.NoError(t, batch.Commit())
	b.wb.Reset()
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, ""), 2, readstore.EncodeBalance(nil, big.NewInt(10)), []byte("bob"))
	requireMetadataLive(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, ""), 2, readstore.EncodeBalance(nil, big.NewInt(100)), []byte("bob"))
}

func TestBalanceBackfillStopsAtLiveCursorAndResumes(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {canonical: {PendingVersion: 2, HighWater: 2}}}
	for i, amount := range []uint64{10, 0, 20} {
		txn := balanceTransaction(amount, 0, "")
		seq := uint64(i + 1)
		log := &commonpb.Log{Sequence: seq, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "main", Log: &commonpb.LedgerLog{Id: seq, Date: &commonpb.Timestamp{Data: seq}, Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransaction{Transaction: txn}}}}}}}}

		writeLogToFSM(t, b, log)
	}
	progress := b.readStore.NewBatch()
	require.NoError(t, b.readStore.WriteProgress(progress, 2))
	require.NoError(t, b.readStore.WriteAuditProgress(progress, 2))
	require.NoError(t, progress.Commit())
	task := &backfillTask{ledger: "main", index: id, bbKey: backfillBBKey("main", id)}
	require.NoError(t, b.processBackfill(context.Background(), make(chan struct{}), task, time.Now().Add(time.Minute)))
	require.Equal(t, uint64(2), task.cursor)
	requireMetadataLive(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, ""), 2, readstore.EncodeBalance(nil, big.NewInt(0)), []byte("bob"))
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, ""), 2, readstore.EncodeBalance(nil, big.NewInt(20)), []byte("bob"))
	// Recreate the task from its durable cursor, as boot recovery does.
	cursor, auditCursor, ok := b.readStore.ReadBackfillProgress(task.bbKey)
	require.True(t, ok)
	require.Equal(t, uint64(2), cursor)
	require.Equal(t, uint64(2), auditCursor)
	task = &backfillTask{ledger: "main", index: id, bbKey: backfillBBKey("main", id), cursor: cursor, auditSequence: auditCursor}
	progress = b.readStore.NewBatch()
	require.NoError(t, b.readStore.WriteProgress(progress, 3))
	require.NoError(t, b.readStore.WriteAuditProgress(progress, 3))
	require.NoError(t, progress.Commit())
	require.NoError(t, b.processBackfill(context.Background(), make(chan struct{}), task, time.Now().Add(time.Minute)))
	require.Equal(t, uint64(3), task.cursor)
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, ""), 2, readstore.EncodeBalance(nil, big.NewInt(0)), []byte("bob"))
	requireMetadataLive(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, ""), 2, readstore.EncodeBalance(nil, big.NewInt(20)), []byte("bob"))
}

func BenchmarkBalanceProjection(b *testing.B) {
	builder := newReverseMapFoldBenchmarkBuilder(b, reverseMapFoldBenchmarkTarget{}, nil)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	builder.putVersionState("main", canonical, readstore.IndexVersionState{CurrentVersion: 1, HighWater: 1})
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[canonical] = &commonpb.Index{Id: id}
	var seq uint64
	b.ReportAllocs()
	b.ReportMetric(2, "cells/op")
	for b.Loop() {
		seq++
		batch := builder.readStore.NewBatch()
		builder.wb.Init(batch)
		builder.wb.SetEventSequence(seq)
		if err := builder.indexBalances(builder.kb, cfg, "main", balanceTransaction(seq, 0, "")); err != nil {
			b.Fatal(err)
		}
		if err := batch.Commit(); err != nil {
			b.Fatal(err)
		}
		builder.wb.Reset()
	}
}

func TestBalanceQueryCheckpointsPreserveSecondMutation(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {canonical: {CurrentVersion: 1, HighWater: 1}}}
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[canonical] = &commonpb.Index{Id: id}
	for i, amount := range []uint64{10, 0} {
		seq := uint64(i + 1)
		batch := b.seedActiveBatch(t)
		b.wb.SetEventSequence(seq)
		require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(amount, 0, "")))
		require.NoError(t, batch.Commit())
		b.wb.Reset()
		require.NoError(t, b.createReadIndexCheckpoint(t.Context(), seq, 0))
	}
	for _, tc := range []struct {
		id    uint64
		value int64
	}{{1, 10}, {2, 0}} {
		ro, err := readstore.OpenReadOnly(b.pebbleStore.QueryCheckpointReadIndexDir(tc.id), noopLogger{})
		require.NoError(t, err)
		prefix := readstore.BalanceIndexPrefixV(dal.NewKeyBuilder(), "main", "USD", 2, "", 1)
		prefix = readstore.EncodeBalance(prefix, big.NewInt(tc.value))
		it, err := readstore.NewEventResolveIterator(ro.DB(), prefix, currentPin)
		require.NoError(t, err)
		var matches []string
		for it.Next() {
			matches = append(matches, string(it.Current()))
		}
		require.NoError(t, it.Err())
		it.Close()
		require.Equal(t, []string{"alice", "bob"}, matches)
		require.NoError(t, ro.Close())
	}
}
