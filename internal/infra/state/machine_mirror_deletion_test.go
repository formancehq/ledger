package state

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestMirrorSyncAfterDeletion(t *testing.T) {
	t.Parallel()
	for _, payload := range []string{"idle", "error"} {
		for _, batching := range []string{"separate", "together", "live"} {
			t.Run(payload+"/"+batching, func(t *testing.T) {
				t.Parallel()
				machine, store, attrs := newTestMachine(t)
				const ledger = "mirror"
				create := createLedgerOrder(ledger)
				create.GetLedgerScoped().GetCreateLedger().Mode = commonpb.LedgerMode_LEDGER_MODE_MIRROR
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, create)))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)
				publication := func(index uint64, update *raftcmdpb.MirrorSyncUpdate) *raftcmdpb.Proposal {
					p := makeProposal(index)
					p.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentMirror)
					p.PredictedIndex = index
					p.ExecutionPlan.CacheEpoch = machine.Registry.Cache.Epoch()
					id, _ := attributes.MakeKey((domain.LedgerKey{Name: ledger}).Bytes())
					p.ExecutionPlan.Attributes = []*raftcmdpb.AttributeCoverage{declareTestPlan(id, dal.SubAttrLedger)}
					p.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{Kind: &raftcmdpb.TechnicalUpdate_MirrorSync{MirrorSync: update}}}
					require.NoError(t, machine.checkStaleProposal(index, p))

					return p
				}
				seed := publication(2, &raftcmdpb.MirrorSyncUpdate{LedgerName: ledger, SourceLogCount: 7, Error: &commonpb.MirrorSyncError{Message: "previous error"}})
				result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, seed))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)
				head, err := query.ReadMirrorSourceHead(store, ledger)
				require.NoError(t, err)
				require.Equal(t, uint64(7), head)
				status, err := query.ReadMirrorStatus(store, ledger)
				require.NoError(t, err)
				require.Equal(t, "previous error", status.GetMessage())
				assertState := func() {
					t.Helper()
					info, err := attrs.Ledger.Get(store, (domain.LedgerKey{Name: ledger}).Bytes())
					require.NoError(t, err)
					if batching == "live" {
						require.Nil(t, info.GetDeletedAt())
						head, err := query.ReadMirrorSourceHead(store, ledger)
						require.NoError(t, err)
						status, err := query.ReadMirrorStatus(store, ledger)
						require.NoError(t, err)
						if payload == "idle" {
							require.Equal(t, uint64(99), head)
							require.Nil(t, status)
						} else {
							require.Equal(t, uint64(7), head)
							require.Equal(t, "late error", status.GetMessage())
						}

						return
					}
					require.NotNil(t, info.GetDeletedAt())
					for _, sub := range []byte{dal.SubPLMirrorSourceHead, dal.SubPLMirrorStatus} {
						key := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZonePerLedger, sub).PutLedgerNameFixed(ledger).Build()
						_, closer, err := store.Get(key)
						if closer != nil {
							require.NoError(t, closer.Close())
						}
						require.ErrorIs(t, err, pebble.ErrNotFound, "deleted mirror projection %x must remain absent", sub)
					}
				}
				update := &raftcmdpb.MirrorSyncUpdate{LedgerName: ledger, SourceLogCount: 99, ClearError: true}
				if payload == "error" {
					update = &raftcmdpb.MirrorSyncUpdate{LedgerName: ledger, Error: &commonpb.MirrorSyncError{Message: "late error"}}
				}
				deletion := makeEntry(t, 3, makeProposal(3, deleteLedgerOrder(ledger)))
				if batching == "live" {
					deletion = makeEntry(t, 3, makeProposal(3))
				}
				late := makeEntry(t, 4, publication(4, update))
				if batching == "separate" {
					result, err = machine.ApplyEntries(t.Context(), store, deletion)
					require.NoError(t, err)
					require.NoError(t, result.Results[0].Error)
					assertState()
					result, err = machine.ApplyEntries(t.Context(), store, late)
				} else {
					result, err = machine.ApplyEntries(t.Context(), store, deletion, late)
				}
				require.NoError(t, err)
				for _, applied := range result.Results {
					require.NoError(t, applied.Error)
				}
				assertState()
				dir := store.DataDir()
				require.NoError(t, store.Close())
				store = openStoreAt(t, dir)
				t.Cleanup(func() { require.NoError(t, store.Close()) })
				recovered := recoverMachineOnStore(t, store)
				require.Equal(t, uint64(4), recovered.LastAppliedIndex())
				assertState()
			})
		}
	}
}
