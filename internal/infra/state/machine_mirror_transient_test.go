package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// A mirror ledger refuses a TRANSIENT account type, so ingestion that leaves a
// matching account non-zero keeps advancing.
func TestMirrorRefusesTransientAccountType(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)

	create := createLedgerOrder("mirror")
	create.GetLedgerScoped().GetCreateLedger().Mode = commonpb.LedgerMode_LEDGER_MODE_MIRROR
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, create)))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, makeProposal(2, addTransientAccountTypeOrder("mirror"))))
	require.NoError(t, err)
	var inMirror *domain.ErrLedgerInMirrorMode
	require.ErrorAs(t, result.Results[0].Error, &inMirror)
	require.True(t, result.Results[0].AuditEntryWritten)
	info, err := attributes.New().Ledger.Get(store, (domain.LedgerKey{Name: "mirror"}).Bytes())
	require.NoError(t, err)
	require.Empty(t, info.GetAccountTypes())

	ingest := mirrorIngestTransaction("mirror", 1, newPosting("world", "clearing:1", "USD", 100))
	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 3, mirrorIngestProposal(3, ingest)))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	requireMirrorPosition(t, store, 1)
}

func addTransientAccountTypeOrder(ledger string) *raftcmdpb.Order {
	return ledgerApplyOrder(ledger, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{
		AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{
			Name:        "clearing",
			Pattern:     "clearing:{id}",
			Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT,
		}},
	}})
}

func ledgerApplyOrder(ledger string, apply *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: apply},
	}}}
}

func mirrorIngestTransaction(ledger string, v2LogID uint64, postings ...*commonpb.Posting) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{MirrorIngest: &raftcmdpb.MirrorIngestOrder{
			Entry: &raftcmdpb.MirrorLogEntry{
				V2LogId: v2LogID,
				Date:    &commonpb.Timestamp{Data: 1700000000},
				Data: &raftcmdpb.MirrorLogEntry_CreatedTransaction{CreatedTransaction: &raftcmdpb.MirrorCreatedTransaction{
					TransactionId: v2LogID - 1,
					Postings:      postings,
				}},
			},
		}},
	}}}
}

// mirrorIngestProposal adds the zero volume preloads and incarnation coverage
// the mirror worker declares for the ingested postings; buildVolumePreloads
// only reads CreateTransaction orders.
func mirrorIngestProposal(id uint64, ingest *raftcmdpb.Order) *raftcmdpb.Proposal {
	proposal := makeProposal(id, ingest)
	ledger := ingest.GetLedgerScoped().GetLedger()
	zero := commonpb.NewUint256FromUint64(0)
	seen := map[domain.VolumeKey]struct{}{}
	incarnations := map[string]struct{}{}
	for _, posting := range ingest.GetLedgerScoped().GetMirrorIngest().GetEntry().GetCreatedTransaction().GetPostings() {
		for _, account := range []string{posting.GetSource(), posting.GetDestination()} {
			if _, ok := incarnations[account]; !ok {
				incarnations[account] = struct{}{}
				accountID, _ := attributes.MakeKey(domain.AccountKey{LedgerName: ledger, Account: account}.Bytes())
				proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, declareTestPlan(accountID, dal.SubAttrAccountIncarnation))
			}
			key := domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Asset: posting.GetAsset()}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			attrID, tag := attributes.MakeKey(key.Bytes())
			proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, preloadTestPlan(
				&raftcmdpb.AttributeID{Id: attrID[:], Tag: tag}, dal.SubAttrVolume,
				rawPreloadNoT(dal.SubAttrVolume, &raftcmdpb.VolumePair{Input: zero, Output: zero}),
			))
		}
	}

	return proposal
}

func requireMirrorPosition(t *testing.T, store *dal.Store, want uint64) {
	t.Helper()
	boundary, err := attributes.New().Boundary.Get(store, (domain.LedgerKey{Name: "mirror"}).Bytes())
	require.NoError(t, err)
	require.Equal(t, want, boundary.GetLastMirrorV2LogId())
}
