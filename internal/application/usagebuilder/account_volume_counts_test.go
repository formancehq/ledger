package usagebuilder

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

func TestAccountVolumeCountsRepeatedClosure(t *testing.T) {
	t.Parallel()
	for _, batchSize := range []int{1, 200} {
		t.Run(fmt.Sprintf("batch=%d", batchSize), func(t *testing.T) {
			t.Parallel()
			primary, usage := newUsageTestStores(t)
			const ledger = "accounts"
			cells := []*commonpb.TouchedVolume{
				touchedVolume("alice", "USD", ""),
				touchedVolume("alice", "USD", "RED"),
				touchedVolume("bob", "USD", ""),
			}
			var entries []seedAuditEntry
			for seq := uint64(1); seq <= 4; seq++ {
				log := createdTxLog(seq*10, ledger, nil, nil, nil, nil, nil)
				if seq%2 == 1 {
					log.GetPayload().GetApply().GetLog().NewKeptVolumes = cells
				} else {
					log.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"alice", "alice", "empty"}
					// Repeated annotations within the operation count once.
					log.GetPayload().GetApply().GetLog().PurgedVolumes = []*commonpb.TouchedVolume{cells[0], cells[0]}
				}
				entries = append(entries, seedAuditEntry{seq: seq, success: true, items: []seedAuditItem{
					{order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{}), logSeq: seq * 10, log: log},
				}})
				if seq == 3 {
					// Bob never closed; only Alice's cells are newly persisted again.
					log.GetPayload().GetApply().GetLog().NewKeptVolumes = cells[:2]
				}
			}
			seedAuditData(t, primary, entries)
			builder := newTestBuilder(primary, usage, batchSize)
			cursor, err := builder.processAuditEntries(t.Context(), 0, time.Time{})
			require.NoError(t, err)
			require.Equal(t, uint64(4), cursor)
			for account, want := range map[string]uint64{"alice": 0, "bob": 1, "empty": 0} {
				count, err := usage.GetAccountVolumeCount(ledger, account)
				require.NoError(t, err)
				require.Equal(t, want, count, account)
			}
			volumes, err := usage.GetCounter(ledger, usagestore.CounterVolume)
			require.NoError(t, err)
			require.Equal(t, uint64(1), volumes)
			evictions, err := usage.GetCounter(ledger, usagestore.CounterEphemeralEvicted)
			require.NoError(t, err)
			require.Equal(t, uint64(4), evictions)
		})
	}
}

func TestAccountVolumeCountsLedgerRecreation(t *testing.T) {
	t.Parallel()
	_, usage := newUsageTestStores(t)
	builder := newTestBuilder(nil, usage, 200)
	const ledger = "recycled"
	key := accountKey{ledger: ledger, account: "alice"}
	// Seed a previously committed incarnation.
	state := newBatchState()
	state.addAccountVolumes(key, 3)
	state.addCounter(ledger, usagestore.CounterVolume, 3)
	require.NoError(t, builder.commitBatch(state, 1))
	state = newBatchState()
	state.addAccountVolumes(key, 2)
	state.markLedgerDeleted(ledger)
	state.addAccountVolumes(key, 1)
	state.addCounter(ledger, usagestore.CounterVolume, 1)
	require.NoError(t, builder.commitBatch(state, 2))
	count, err := usage.GetAccountVolumeCount(ledger, "alice")
	require.NoError(t, err)
	require.Equal(t, uint64(1), count)
	state = newBatchState()
	entry := newEntryVolumeState()
	entry.closedAccounts[key] = struct{}{}
	require.NoError(t, builder.closeAccounts(state, entry))
	require.NoError(t, builder.commitBatch(state, 3))
	count, err = usage.GetCounter(ledger, usagestore.CounterEphemeralEvicted)
	require.NoError(t, err)
	require.Equal(t, uint64(1), count)
}

func TestAccountVolumeCountsResumeAfterReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := usagestore.New(dir, logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	builder := newTestBuilder(nil, store, 200)
	state, entry := newBatchState(), newEntryVolumeState()
	applyVolumeAnnotations("ledger", logVolumeAnnotations{newKept: []*commonpb.TouchedVolume{
		touchedVolume("alice", "USD", ""), touchedVolume("alice", "EUR", "RED"),
	}}, state, entry)
	require.NoError(t, builder.commitBatch(state, 1))
	require.NoError(t, store.Close())
	store, err = usagestore.New(dir, logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	builder = newTestBuilder(nil, store, 200)
	cursor, err := store.ReadProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor)
	state, entry = newBatchState(), newEntryVolumeState()
	applyVolumeAnnotations("ledger", logVolumeAnnotations{purgedAccounts: []string{"alice"}}, state, entry)
	require.NoError(t, builder.closeAccounts(state, entry))
	require.NoError(t, builder.commitBatch(state, 2))
	count, err := store.GetCounter("ledger", usagestore.CounterVolume)
	require.NoError(t, err)
	require.Zero(t, count)
	count, err = store.GetCounter("ledger", usagestore.CounterEphemeralEvicted)
	require.NoError(t, err)
	require.Equal(t, uint64(2), count)
}

func TestAccountVolumeCountsUnderflowDoesNotPublish(t *testing.T) {
	t.Parallel()
	_, usage := newUsageTestStores(t)
	builder := newTestBuilder(nil, usage, 200)
	state, entry := newBatchState(), newEntryVolumeState()
	applyVolumeAnnotations("ledger", logVolumeAnnotations{purged: []*commonpb.TouchedVolume{
		touchedVolume("missing", "USD", ""),
	}}, state, entry)
	state.addCounter("ledger", usagestore.CounterPosting, 1)
	require.ErrorContains(t, builder.commitBatch(state, 1), "underflow")
	cursor, err := usage.ReadProgress()
	require.NoError(t, err)
	require.Zero(t, cursor)
	for _, id := range []byte{usagestore.CounterVolume, usagestore.CounterEphemeralEvicted, usagestore.CounterPosting} {
		count, err := usage.GetCounter("ledger", id)
		require.NoError(t, err)
		require.Zero(t, count)
	}
}

func TestAccountVolumeCountsGroupedLifetimesMatchSplit(t *testing.T) {
	t.Parallel()
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprintf("grouped=%t", grouped), func(t *testing.T) {
			t.Parallel()
			primary, usage := newUsageTestStores(t)
			const ledger = "ledger"
			cell := touchedVolume("alice", "USD", "RED")
			var entries []seedAuditEntry
			for i := range uint64(5) {
				log := createdTxLog(i+1, ledger, nil, nil, nil, nil, nil)
				if i%2 == 0 {
					log.GetPayload().GetApply().GetLog().NewKeptVolumes = []*commonpb.TouchedVolume{cell, cell}
				} else {
					log.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"alice", "alice"}
				}
				item := seedAuditItem{order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{}), logSeq: i + 1, log: log}
				if grouped && len(entries) > 0 {
					entries[0].items = append(entries[0].items, item)
				} else {
					entries = append(entries, seedAuditEntry{seq: i + 1, success: true, items: []seedAuditItem{item}})
				}
			}
			seedAuditData(t, primary, entries)
			builder := newTestBuilder(primary, usage, 200)
			_, err := builder.processAuditEntries(t.Context(), 0, time.Time{})
			require.NoError(t, err)
			count, err := usage.GetAccountVolumeCount(ledger, "alice")
			require.NoError(t, err)
			require.Equal(t, uint64(1), count)
			count, err = usage.GetCounter(ledger, usagestore.CounterVolume)
			require.NoError(t, err)
			require.Equal(t, uint64(1), count)
			count, err = usage.GetCounter(ledger, usagestore.CounterEphemeralEvicted)
			require.NoError(t, err)
			require.Equal(t, uint64(2), count)
		})
	}
}
