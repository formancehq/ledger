package indexbuilder

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// heldCellsHistory is one ledger's history in which only world and multi
// still hold a USD/2 cell at the end:
//   - e:split is funded by one proposal and drained by the next;
//   - e:single is funded and drained inside one proposal, so both logs carry
//     the eviction;
//   - multi keeps its uncolored cell after its RED cell is drained.
func heldCellsHistory(ledger string) []*commonpb.Log {
	evict := func(log *commonpb.Log, purged, ephemeral []*commonpb.TouchedVolume) *commonpb.Log {
		ll := log.GetPayload().GetApply().GetLog()
		ll.PurgedVolumes = purged
		ll.EphemeralVolumes = ephemeral

		return log
	}
	single := []*commonpb.TouchedVolume{{Account: "e:single", Asset: "USD/2"}}

	return []*commonpb.Log{
		makeCreatedTxLog(1, ledger, 1, []*commonpb.Posting{{Source: "world", Destination: "e:split", Asset: "USD/2"}}),
		evict(makeCreatedTxLog(2, ledger, 2, []*commonpb.Posting{{Source: "e:split", Destination: "world", Asset: "USD/2"}}),
			[]*commonpb.TouchedVolume{{Account: "e:split", Asset: "USD/2"}}, nil),
		evict(makeCreatedTxLog(3, ledger, 3, []*commonpb.Posting{{Source: "world", Destination: "e:single", Asset: "USD/2"}}), nil, single),
		evict(makeCreatedTxLog(4, ledger, 4, []*commonpb.Posting{{Source: "e:single", Destination: "world", Asset: "USD/2"}}), nil, single),
		makeCreatedTxLog(5, ledger, 5, []*commonpb.Posting{
			{Source: "world", Destination: "multi", Asset: "USD/2", Color: "RED"},
			{Source: "world", Destination: "multi", Asset: "USD/2"},
		}),
		evict(makeCreatedTxLog(6, ledger, 6, []*commonpb.Posting{{Source: "multi", Destination: "world", Asset: "USD/2", Color: "RED"}}),
			[]*commonpb.TouchedVolume{{Account: "multi", Asset: "USD/2", Color: "RED"}}, nil),
	}
}

// Membership follows the cells still held at each pin, whichever fold path
// writes the events, and does not depend on how logs were grouped.
func TestAccountAssetMembershipFollowsHeldCells(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"live", "replay", "fast-postings"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			b := newTestBuilderWithStore(t)
			cfg := acctAssetConfig()
			proposals := newTestAppliedProposalSync(testAppliedProposal(1, 1, 6, "test"))
			b.initBatch(b.readStore.NewBatch())
			for _, log := range heldCellsHistory("test") {
				b.wb.SetEventSequence(log.GetSequence())
				ll := log.GetPayload().GetApply().GetLog()
				switch mode {
				case "live":
					require.NoError(t, b.indexPayload(b.kb, cfg, "test", ll.GetData().GetPayload(), proposals.excludedForLog(log.GetSequence(), "test", ll)))
				case "replay":
					require.NoError(t, b.indexLogEntry(cfg, log, proposals))
				case "fast-postings":
					data, err := log.MarshalVT()
					require.NoError(t, err)
					var parsed parsedLog
					require.NoError(t, parsePostingsFromLog(data, &parsed))
					excluded := proposals.excludedForLog(parsed.Sequence, parsed.Ledger, &parsed)
					for _, p := range parsed.Postings {
						require.NoError(t, b.indexPostingAddressMappings(b.kb, cfg, parsed.Ledger, parsed.TxID, p.Source, p.Destination, p.Asset, p.Color, false, false, false, excluded))
					}
				}
			}
			require.NoError(t, proposals.err())
			require.NoError(t, b.wb.Flush())

			prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), "test", "USD", 2)
			require.Equal(t, []string{"e:split", "world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 1))
			require.Equal(t, []string{"world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 4))
			require.Equal(t, []string{"multi", "world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 5))
			require.Equal(t, []string{"multi", "world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 6))
		})
	}
}

func TestPurgedAccountMembershipSeesUncommittedCells(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	cfg := acctAssetConfig()
	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(10)
	require.NoError(t, b.writeAccountByAssetDedup(b.kb, "test", "accounts:a", "", "USD", 2, readstore.IndexEventAdd))
	require.NoError(t, b.writeAccountByAssetDedup(b.kb, "test", "accounts:a", "RED", "USD", 2, readstore.IndexEventAdd))
	require.NoError(t, b.writeAccountByAssetDedup(b.kb, "test", "accounts:b", "", "USD", 2, readstore.IndexEventAdd))
	b.wb.SetEventSequence(20)
	require.NoError(t, b.indexPurgedAccountMembership(cfg, "test", "accounts:a"))
	require.NoError(t, b.wb.Flush())
	prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), "test", "USD", 2)
	require.Equal(t, []string{"accounts:a", "accounts:b"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 19))
	require.Equal(t, []string{"accounts:b"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 20))
}

func TestPurgedAccountMembershipSameLogPosting(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	cfg := acctAssetConfig()
	log := makeCreatedTxLog(20, "test", 1, []*commonpb.Posting{{Source: "accounts:a", Destination: "world", Asset: "USD/2"}})
	ll := log.GetPayload().GetApply().GetLog()
	ll.PurgedVolumes = []*commonpb.TouchedVolume{{Account: "accounts:a", Asset: "USD/2"}}
	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(log.GetSequence())
	excluded := &postingExclusions{evicted: extractPurgedVolumes(ll)}
	// The posting must write a DEL rather than a same-sequence ADD, because
	// ADD wins a same-sequence tie in event-key order.
	require.NoError(t, b.indexPayload(b.kb, cfg, "test", ll.GetData().GetPayload(), excluded))
	require.NoError(t, b.indexPurgedAccountMembership(cfg, "test", "accounts:a"))
	require.NoError(t, b.wb.Flush())
	prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), "test", "USD", 2)
	require.Equal(t, []string{"world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 20))
}

// The live fold writes a drain's DEL while the backfill is still behind its
// funding log, and event GC reclaims that DEL. The backfill replays every log
// up to the live cursor, so it writes the DEL again after the older ADD and the
// drained cells are not held once the index is promoted.
func TestAccountAssetBackfillRestoresEvictionsReclaimedByGC(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	const ledger = "test"
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET)
	canonical := indexes.Canonical(id)
	persistLedgerAndIndexRegistry(t, b, ledger, id)
	logs := heldCellsHistory(ledger)
	for _, log := range logs {
		writeLogToFSM(t, b, log)
	}
	writeAppliedProposalToFSM(t, b, 1, 1, 6)
	globalCursor, err := query.ReadLastSequence(mustReadHandle(t, b))
	require.NoError(t, err)
	persistLedgerHistory(t, b, ledger, ledgerHistoryNonEmpty)

	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(1)
	require.NoError(t, b.handleCreatedIndexLog(ledger, &commonpb.CreatedIndexLog{Id: id}))
	require.NoError(t, b.wb.Flush())
	require.Len(t, b.backfillTasks, 1)

	// Live fold of the three draining logs only: each cell holds a lone DEL.
	proposals := newTestAppliedProposalSync(testAppliedProposal(1, 1, 6, ledger))
	b.initBatch(b.readStore.NewBatch())
	for _, i := range []int{1, 3, 5} {
		b.wb.SetEventSequence(logs[i].GetSequence())
		require.NoError(t, b.indexLogEntry(acctAssetConfig(), logs[i], proposals))
	}
	require.NoError(t, proposals.err())
	require.NoError(t, b.wb.Flush())

	prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), ledger, "USD", 2)
	withDEL := countReadstorePrefix(t, b, prefix)
	changed, next, err := b.gcEventZone(readstore.PrefixAccountByAsset, nil, globalCursor+1, 1<<20)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Positive(t, changed)
	require.Equal(t, withDEL-changed, countReadstorePrefix(t, b, prefix))
	require.Equal(t, map[string]struct{}{"world": {}}, scanAccountByAsset(t, b.readStore, ledger, "USD", 2))

	b.backfillBudget = time.Second
	stop := make(chan struct{})
	for range 10 {
		if len(b.backfillTasks) == 0 {
			break
		}
		b.processBackfills(context.Background(), stop, globalCursor)
	}
	require.Empty(t, b.backfillTasks)

	current, pending := b.versionFor(ledger, canonical)
	require.Equal(t, uint32(1), current)
	require.Zero(t, pending)
	require.Equal(t, map[string]struct{}{"multi": {}, "world": {}}, scanAccountByAsset(t, b.readStore, ledger, "USD", 2))
}

// A read store from before per-cell events is upgraded when it is reopened;
// boot then schedules the initial build and the backfill restores membership
// from history.
func TestBootRebuildsAccountAssetIndexAfterFormatUpgrade(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	rsDir := t.TempDir()
	openStore := func() {
		store, err := readstore.New(rsDir, noopLogger{}, readstore.DefaultConfig())
		require.NoError(t, err)
		b.readStore = store
	}
	openStore()
	t.Cleanup(func() { _ = b.readStore.Close() })

	const ledger = "test"
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET)
	canonical := indexes.Canonical(id)
	persistLedgerAndIndexRegistry(t, b, ledger, id)
	for _, log := range heldCellsHistory(ledger) {
		writeLogToFSM(t, b, log)
	}
	writeAppliedProposalToFSM(t, b, 1, 1, 6)
	globalCursor, err := query.ReadLastSequence(mustReadHandle(t, b))
	require.NoError(t, err)

	persistLedgerHistory(t, b, ledger, ledgerHistoryNonEmpty)
	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(1)
	require.NoError(t, b.handleCreatedIndexLog(ledger, &commonpb.CreatedIndexLog{Id: id}))
	require.NoError(t, b.wb.Flush())
	driveBackfills := func() {
		t.Helper()
		b.backfillBudget = time.Second
		stop := make(chan struct{})
		for range 10 {
			if len(b.backfillTasks) == 0 {
				break
			}
			b.processBackfills(context.Background(), stop, globalCursor)
		}
		require.Empty(t, b.backfillTasks)
	}
	driveBackfills()
	current, _ := b.versionFor(ledger, canonical)
	require.Equal(t, uint32(1), current)

	// Reproduce an older store: no marker and a colorless touch row for a
	// drained account.
	kb := dal.NewKeyBuilder()
	legacy := kb.Reset().PutByte(readstore.PrefixAccountByAsset).PutLedgerNameFixed(ledger).
		PutStringNull("USD").PutByte(2).PutStringNull("e:split").PutUint64(1).PutByte(readstore.IndexEventAdd).Build()
	seed := b.readStore.NewBatch()
	require.NoError(t, seed.DeleteKey(readstore.AccountAssetFormatKey()))
	require.NoError(t, seed.SetBytes(legacy, nil))
	require.NoError(t, b.readStore.WriteProgress(seed, globalCursor))
	require.NoError(t, seed.Commit())
	// The read store runs without a WAL: only flushed writes survive Close.
	require.NoError(t, b.readStore.DB().Flush())
	require.NoError(t, b.readStore.Close())
	openStore()

	state, ok, err := b.readStore.ReadIndexVersionState(ledger, canonical)
	require.NoError(t, err)
	require.True(t, ok)
	require.Zero(t, state.CurrentVersion)
	require.Equal(t, uint32(2), state.PendingVersion)

	_, _, err = b.bootInit(context.Background())
	require.NoError(t, err)
	require.Len(t, b.backfillTasks, 1)
	driveBackfills()

	current, pending := b.versionFor(ledger, canonical)
	require.Equal(t, uint32(2), current)
	require.Zero(t, pending)
	require.Equal(t, map[string]struct{}{"multi": {}, "world": {}}, scanAccountByAsset(t, b.readStore, ledger, "USD", 2))
}
