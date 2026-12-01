package indexbuilder

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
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

// A read store from before per-cell events is rebuilt once at boot: the zone
// is cleared, the live account-asset index goes back to an initial build at a
// fresh version, and the backfill restores membership from history.
func TestUpgradeAccountAssetFormatRebuildsIndex(t *testing.T) {
	t.Parallel()

	b := newTestBuilderWithStore(t)
	const ledger = "test"
	for _, log := range heldCellsHistory(ledger) {
		writeLogToFSM(t, b, log)
	}
	writeAppliedProposalToFSM(t, b, 1, 1, 6)
	globalCursor, err := query.ReadLastSequence(mustReadHandle(t, b))
	require.NoError(t, err)

	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET)
	canonical := indexes.Canonical(id)
	seedCachedLedgerHistory(b, ledger, ledgerHistoryNonEmpty)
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

	// Reproduce an older store: no marker, a colorless touch row for a drained
	// account, a stale backfill cursor, and a dropped index on another ledger.
	kb := dal.NewKeyBuilder()
	legacy := kb.Reset().PutByte(readstore.PrefixAccountByAsset).PutLedgerNameFixed(ledger).
		PutStringNull("USD").PutByte(2).PutStringNull("e:split").PutUint64(1).PutByte(readstore.IndexEventAdd).Build()
	seed := b.readStore.NewBatch()
	require.NoError(t, seed.DeleteKey(readstore.AccountAssetFormatKey()))
	require.NoError(t, seed.SetBytes(legacy, nil))
	require.NoError(t, b.readStore.WriteBackfillProgress(seed, backfillBBKey(ledger, id), 6))
	tombstone := readstore.IndexVersionState{HighWater: 4}
	require.NoError(t, b.readStore.WriteIndexVersionState(seed, "dropped", canonical, tombstone))
	require.NoError(t, seed.Commit())

	require.NoError(t, b.upgradeAccountAssetFormat())

	format, marked, err := readstore.ReadAccountAssetFormat(b.readStore.DB())
	require.NoError(t, err)
	require.True(t, marked)
	require.Equal(t, readstore.AccountAssetFormatCells, format)
	_, closer, err := b.readStore.DB().Get(legacy)
	require.ErrorIs(t, err, pebble.ErrNotFound)
	if closer != nil {
		require.NoError(t, closer.Close())
	}
	_, hasCursor := b.readStore.ReadBackfillProgress(backfillBBKey(ledger, id))
	require.False(t, hasCursor)
	state, ok, err := b.readStore.ReadIndexVersionState(ledger, canonical)
	require.NoError(t, err)
	require.True(t, ok)
	requireInitialBuild(t, state, 2)
	state, ok, err = b.readStore.ReadIndexVersionState("dropped", canonical)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, state.Tombstoned())
	require.Equal(t, tombstone.HighWater, state.HighWater)

	// A second boot finds the marker and changes nothing.
	require.NoError(t, b.upgradeAccountAssetFormat())
	state, _, err = b.readStore.ReadIndexVersionState(ledger, canonical)
	require.NoError(t, err)
	requireInitialBuild(t, state, 2)

	// Boot restores the rebuilt state and schedules the initial backfill.
	b.backfillTasks = nil
	b.indexVersions = nil
	entries, err := b.readStore.ReadAllIndexVersionStatesFrom(b.readStore.DB())
	require.NoError(t, err)
	for _, e := range entries {
		b.putVersionState(e.LedgerName, e.CanonicalID, e.State)
	}
	seedCachedLedgerHistory(b, "dropped", ledgerHistoryNonEmpty)
	require.NoError(t, b.restoreIndexConfigFromVersions())
	require.Len(t, b.backfillTasks, 1)
	driveBackfills()

	current, pending := b.versionFor(ledger, canonical)
	require.Equal(t, uint32(2), current)
	require.Zero(t, pending)
	require.Equal(t, map[string]struct{}{"multi": {}, "world": {}}, scanAccountByAsset(t, b.readStore, ledger, "USD", 2))
}

func requireInitialBuild(t *testing.T, state readstore.IndexVersionState, version uint32) {
	t.Helper()
	require.Zero(t, state.CurrentVersion)
	require.Equal(t, version, state.PendingVersion)
	require.Equal(t, version, state.HighWater)
	require.Zero(t, state.ActivationSequence)
	require.Zero(t, state.PreviousVersion)
}
