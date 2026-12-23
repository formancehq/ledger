package indexbuilder

import (
	"bytes"
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func balanceTransaction(previous int64, input, output uint64, color string) *commonpb.Transaction {
	next := new(big.Int).Sub(new(big.Int).SetUint64(input), new(big.Int).SetUint64(output))
	delta := new(big.Int).Sub(next, big.NewInt(previous))
	source, destination := "alice", "bob"
	if delta.Sign() < 0 {
		source, destination = destination, source
	}
	amount := new(big.Int).Abs(delta)
	// These small fixtures fit in uint64; production uses the full Uint256.
	entries := func(in, out uint64) *commonpb.VolumesByAssets {
		return &commonpb.VolumesByAssets{Volumes: []*commonpb.VolumeEntry{{Asset: "USD/2", Color: color, Volumes: &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(in), Output: commonpb.NewBigUintFromUint64(out)}}}}
	}

	return &commonpb.Transaction{Postings: []*commonpb.Posting{{Source: source, Destination: destination, Asset: "USD/2", Color: color, Amount: commonpb.NewUint256FromUint64(amount.Uint64())}}, PostCommitVolumes: &commonpb.PostCommitVolumes{VolumesByAccount: map[string]*commonpb.VolumesByAssets{"bob": entries(input, output), "alice": entries(output, input)}}}
}

func TestBalanceProjectionTransitionsAndColors(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	cfg := newLedgerIndexConfig()
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	cfg.byCanonical[indexes.Canonical(id)] = &commonpb.Index{Id: id}
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {indexes.Canonical(id): {CurrentVersion: 1, HighWater: 1}}}
	for i, txn := range []*commonpb.Transaction{balanceTransaction(0, 10, 0, ""), balanceTransaction(10, 10, 10, ""), balanceTransaction(0, 10, 15, ""), balanceTransaction(0, 7, 0, "red")} {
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
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(10, 100, 0, "")))
	require.True(t, b.wb.Empty(), "newer live data must not precede the historical replay")
	cfg.balanceReplay = true
	b.wb.SetEventSequence(1)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(0, 10, 0, "")))
	b.wb.SetEventSequence(5)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(10, 100, 0, "")))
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
	for i, volumes := range []struct {
		previous      int64
		input, output uint64
	}{{0, 10, 0}, {10, 10, 10}, {0, 30, 10}} {
		txn := balanceTransaction(volumes.previous, volumes.input, volumes.output, "")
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
		if err := builder.indexBalances(builder.kb, cfg, "main", balanceTransaction(int64(seq-1), seq, 0, "")); err != nil {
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
	for i, volumes := range []struct {
		previous      int64
		input, output uint64
	}{{0, 10, 0}, {10, 10, 10}} {
		seq := uint64(i + 1)
		batch := b.seedActiveBatch(t)
		b.wb.SetEventSequence(seq)
		require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(volumes.previous, volumes.input, volumes.output, "")))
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
		if tc.value == 0 {
			require.Equal(t, []string{"alice", "bob"}, matches)
		} else {
			require.Equal(t, []string{"bob"}, matches)
		}
		require.NoError(t, ro.Close())
	}
}

func TestBalanceProjectionOmitsReverseMap(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[canonical] = &commonpb.Index{Id: id}
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {canonical: {CurrentVersion: 1, HighWater: 1}}}
	batch := b.seedActiveBatch(t)
	b.wb.SetEventSequence(1)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", balanceTransaction(0, 10, 0, "")))
	require.NoError(t, batch.Commit())
	b.wb.Reset()
	prefix := dal.NewKeyBuilder().PutByte(readstore.PrefixReverseMap).PutLedgerNameFixed("main").PutNamespace(readstore.NamespaceBalance).Consume()
	it, err := b.readStore.DB().NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: dal.PrefixUpperBound(prefix)})
	require.NoError(t, err)
	defer func() { require.NoError(t, it.Close()) }()
	require.False(t, it.First(), "balance projection must not write reverse-map bookkeeping")
	require.NoError(t, it.Error())
}

// Aggregate all postings before deriving a cell's previous balance: self
// transfers and offsetting postings cannot be projected as intermediate states.
func TestBalanceProjectionAggregatesPostings(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[canonical] = &commonpb.Index{Id: id}
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {canonical: {CurrentVersion: 1, HighWater: 1}}}
	posting := func(source, destination, asset, color string, amount uint64) *commonpb.Posting {
		return &commonpb.Posting{Source: source, Destination: destination, Asset: asset, Color: color, Amount: commonpb.NewUint256FromUint64(amount)}
	}
	entries := func(in, out uint64) *commonpb.VolumesByAssets {
		return &commonpb.VolumesByAssets{Volumes: []*commonpb.VolumeEntry{
			{Asset: "USD/2", Volumes: &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(in), Output: commonpb.NewBigUintFromUint64(out)}},
			{Asset: "USD/2", Color: "BLUE", Volumes: &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(4), Output: commonpb.NewBigUintFromUint64(4)}},
			{Asset: "EUR/2", Volumes: &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(2), Output: commonpb.NewBigUintFromUint64(2)}},
		}}
	}
	txn := &commonpb.Transaction{Postings: []*commonpb.Posting{
		posting("alice", "bob", "USD/2", "", 10), posting("bob", "alice", "USD/2", "", 3), posting("alice", "alice", "USD/2", "", 7),
		posting("alice", "alice", "USD/2", "BLUE", 4), posting("alice", "alice", "EUR/2", "", 2),
	}, PostCommitVolumes: &commonpb.PostCommitVolumes{VolumesByAccount: map[string]*commonpb.VolumesByAssets{
		"alice": entries(10, 17), "bob": {Volumes: []*commonpb.VolumeEntry{{Asset: "USD/2", Volumes: &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(10), Output: commonpb.NewBigUintFromUint64(3)}}}},
	}}}
	// BLUE/EUR self transfers create retained zero cells independently.
	batch := b.seedActiveBatch(t)
	b.wb.SetEventSequence(1)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", txn))
	require.NoError(t, batch.Commit())
	b.wb.Reset()
	field := readstore.BalanceIndexField("USD", 2, "")
	requireMetadataLive(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(-7)), []byte("alice"))
	requireMetadataLive(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(7)), []byte("bob"))
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(0)), []byte("alice"))
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(3)), []byte("bob"))
	for _, cell := range []struct{ asset, color string }{{"USD", "BLUE"}, {"EUR", ""}} {
		requireMetadataLive(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField(cell.asset, 2, cell.color), 1, readstore.EncodeBalance(nil, big.NewInt(0)), []byte("alice"))
	}
	// Reverse the entire transaction, including its self transfers.
	revert := proto.Clone(txn).(*commonpb.Transaction)
	for _, p := range revert.GetPostings() {
		p.Source, p.Destination = p.GetDestination(), p.GetSource()
	}
	revert.PostCommitVolumes.VolumesByAccount["alice"].Volumes[0].Volumes = &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(27), Output: commonpb.NewBigUintFromUint64(27)}
	revert.PostCommitVolumes.VolumesByAccount["bob"].Volumes[0].Volumes = &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(13), Output: commonpb.NewBigUintFromUint64(13)}
	revert.PostCommitVolumes.VolumesByAccount["alice"].Volumes[1].Volumes = &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(8), Output: commonpb.NewBigUintFromUint64(8)}
	revert.PostCommitVolumes.VolumesByAccount["alice"].Volumes[2].Volumes = &commonpb.Volumes{Input: commonpb.NewBigUintFromUint64(4), Output: commonpb.NewBigUintFromUint64(4)}
	batch = b.seedActiveBatch(t)
	b.wb.SetEventSequence(2)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", revert))
	require.NoError(t, batch.Commit())
	b.wb.Reset()
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(-7)), []byte("alice"))
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(7)), []byte("bob"))
	require.Equal(t, []string{"alice", "bob"}, resolveMetadataEvents(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(0))))
}

func TestBalanceProjectionContinuesLookupBasedIndex(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[canonical] = &commonpb.Index{Id: id}
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {canonical: {CurrentVersion: 1, HighWater: 1}}}
	field := readstore.BalanceIndexField("USD", 2, "")
	batch := b.seedActiveBatch(t)
	b.wb.SetEventSequence(1)
	// Seed exactly the rows produced by the lookup-based builder.
	for account, value := range map[string]int64{"alice": -10, "bob": 10} {
		reverse := append(bytes.Clone(readstore.ReverseMapVersionPrefix(b.kb, "main", readstore.NamespaceBalance, field, 1)), []byte(account)...)
		require.NoError(t, b.wb.ReplaceMetadataIndexV(b.kb, reverse, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(value)), nil, []byte(account)))
	}
	require.NoError(t, batch.Commit())
	b.wb.Reset()
	txn := balanceTransaction(10, 10, 10, "")
	// Cancellation must leave the prior complete projection; retry uses the log
	// again, without any balance-specific mutable bookkeeping to restore.
	batch = b.seedActiveBatch(t)
	b.wb.SetEventSequence(2)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", txn))
	require.NoError(t, batch.Cancel())
	b.wb.Reset()
	requireMetadataLive(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(10)), []byte("bob"))
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(0)), []byte("bob"))
	batch = b.seedActiveBatch(t)
	b.wb.SetEventSequence(2)
	require.NoError(t, b.indexBalances(b.kb, cfg, "main", txn))
	require.NoError(t, batch.Commit())
	b.wb.Reset()
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(10)), []byte("bob"))
	requireMetadataDead(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(-10)), []byte("alice"))
	require.Equal(t, []string{"alice", "bob"}, resolveMetadataEvents(t, b, "main", readstore.NamespaceBalance, field, 1, readstore.EncodeBalance(nil, big.NewInt(0))))
	// Legacy rows remain readable and stale; the variant never consults them.
	for account, value := range map[string]int64{"alice": -10, "bob": 10} {
		reverse := append(bytes.Clone(readstore.ReverseMapVersionPrefix(b.kb, "main", readstore.NamespaceBalance, field, 1)), []byte(account)...)
		got, closer, err := b.readStore.DB().Get(reverse)
		require.NoError(t, err)
		require.Equal(t, readstore.EncodeBalance(nil, big.NewInt(value)), got)
		require.NoError(t, closer.Close())
	}
}

// A busy bucket must not require an idle scheduler pass to make an index ready.
func TestBalanceBackfillPromotesInReplaySchedulerPass(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	b.backfillBudget = time.Minute
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE)
	canonical := indexes.Canonical(id)
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{"main": {canonical: {PendingVersion: 2, HighWater: 2}}}
	for seq := uint64(1); seq <= 4; seq++ {
		ledger := "other"
		if seq == 1 {
			ledger = "main"
		}
		log := &commonpb.Log{Sequence: seq, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: ledger, Log: &commonpb.LedgerLog{Id: seq, Date: &commonpb.Timestamp{Data: seq}, Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransaction{Transaction: balanceTransaction(0, 10, 0, "")}}}}}}}}
		writeLogToFSM(t, b, log)
	}
	task := &backfillTask{ledger: "main", index: id, bbKey: backfillBBKey("main", id)}
	b.backfillTasks = []*backfillTask{task}
	// The live fold advances before every pass, including foreign-ledger logs.
	for seq := uint64(2); seq <= 4; seq++ {
		progress := b.readStore.NewBatch()
		require.NoError(t, b.readStore.WriteProgress(progress, seq))
		require.NoError(t, b.readStore.WriteAuditProgress(progress, seq))
		require.NoError(t, progress.Commit())
		b.processBackfills(t.Context(), make(chan struct{}), seq)
		if len(b.backfillTasks) == 0 {
			break
		}
		require.Equal(t, seq, task.cursor)
		require.Equal(t, seq, task.auditSequence)
	}
	require.Empty(t, b.backfillTasks, "reaching the live boundary must promote without waiting for an idle pass")
	require.Equal(t, uint64(2), task.cursor, "promotion happens in the first catch-up pass, including the foreign log")
	state, ok := b.versionStateFor("main", canonical)
	require.True(t, ok)
	require.Equal(t, uint32(2), state.CurrentVersion)
	require.Zero(t, state.PendingVersion)
	durable, present, err := b.readStore.ReadIndexVersionState("main", canonical)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, state.CurrentVersion, durable.CurrentVersion)
	require.Zero(t, durable.PendingVersion)
	require.Equal(t, state.HighWater, durable.HighWater)
	_, _, exists := b.readStore.ReadBackfillProgress(task.bbKey)
	require.False(t, exists, "promotion removes the durable replay cursor")
	requireMetadataLive(t, b, "main", readstore.NamespaceBalance, readstore.BalanceIndexField("USD", 2, ""), 2, readstore.EncodeBalance(nil, big.NewInt(10)), []byte("bob"))
}
