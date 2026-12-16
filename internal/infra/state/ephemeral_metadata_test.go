package state

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func ephemeralMetadataOrder(ledger, address string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{
				Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: address}}},
				Metadata: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")},
			}},
		}},
	}}}
}

func TestEphemeralMetadataRequiresOperationNonzeroBalance(t *testing.T) {
	t.Parallel()
	const ledger, address = "metadata", "holds:one"
	for _, tc := range []struct {
		name   string
		funded bool
		mode   string
		reject bool
	}{
		{name: "unfunded standalone", reject: true},
		{name: "metadata only script", mode: "script", reject: true},
		{name: "funding script", mode: "script-funding"},
		{name: "purged standalone", mode: "purged", reject: true},
		{name: "transaction unrelated to metadata account", mode: "unrelated", reject: true},
		{name: "funding transaction", mode: "transaction"},
		{name: "metadata before funding in batch", mode: "before", reject: true},
		{name: "metadata after funding in batch", mode: "after"},
		{name: "open account update", funded: true},
		{name: "partial drain keeps other asset", funded: true, mode: "partial"},
		{name: "terminal drain with metadata", funded: true, mode: "drain"},
		{name: "zero net funding", mode: "zero", reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTestMachine(t)
			index := uint64(0)
			apply := func(orders ...*raftcmdpb.Order) *ApplyResult {
				t.Helper()
				index++
				proposal := makeProposal(index, orders...)
				metaKey := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: address}, Key: "owner"}
				metadata, incarnation := declareAccountTestPlan(metaKey.AccountKey, metaKey.Bytes(), dal.SubAttrMetadata)
				proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, metadata, incarnation)
				for _, acct := range []string{"world", address} {
					key := domain.NewVolumeKey(ledger, acct, "USD", "")
					volume, owner := declareAccountTestPlan(key.AccountKey, key.Bytes(), dal.SubAttrVolume)
					proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, volume, owner)
				}
				proposal.ExecutionPlan.Attributes = uniqueTestPlans(proposal.GetExecutionPlan().GetAttributes())
				result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, proposal))
				require.NoError(t, err)

				return &result.Results[0]
			}
			require.NoError(t, apply(createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{
				"holds": {Pattern: "holds:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
			})).Error)
			fund := func() *raftcmdpb.Order {
				return createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10))
			}
			if tc.funded || tc.mode == "purged" {
				require.NoError(t, apply(fund()).Error)
			}
			if tc.mode == "purged" {
				require.NoError(t, apply(createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10))).Error)
			}
			if tc.mode == "partial" {
				require.NoError(t, apply(createTransactionOrder(ledger, true, newPosting("world", address, "EUR", 5))).Error)
			}
			orders := []*raftcmdpb.Order{ephemeralMetadataOrder(ledger, address)}
			switch tc.mode {
			case "script", "script-funding":
				order := fund()
				tx := order.GetLedgerScoped().GetApply().GetCreateTransaction()
				tx.Script = &commonpb.Script{Plain: `set_account_meta(@holds:one, "owner", "alice")`}
				if tc.mode == "script-funding" {
					tx.Script.Plain += ` send [USD 10] (source = @world destination = @holds:one)`
					tx.Postings = nil
					orders = []*raftcmdpb.Order{order}
				} else {
					order.GetLedgerScoped().GetApply().Data = &raftcmdpb.LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: &raftcmdpb.ExecuteNumscriptOrder{Script: tx.GetScript()}}
					orders = []*raftcmdpb.Order{order}
				}

			case "transaction", "unrelated":
				target := address
				if tc.mode == "unrelated" {
					target = "holds:other"
				}
				tx := createTransactionOrder(ledger, true, newPosting("world", target, "USD", 10))
				tx.GetLedgerScoped().GetApply().GetCreateTransaction().AccountMetadata = map[string]*commonpb.MetadataMap{
					address: {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")}},
				}
				orders = []*raftcmdpb.Order{tx}
			case "before":
				orders = append(orders, fund())
			case "after":
				orders = append([]*raftcmdpb.Order{fund()}, orders...)
			case "drain", "partial":
				orders = append(orders, createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10)))
			case "zero":
				orders = append(orders, fund(), createTransactionOrder(ledger, true, newPosting(address, "world", "USD", 10)))
			}
			before := readBusinessProjections(t, store, attrs)
			result := apply(orders...)
			metadataKey := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: address}, Key: "owner"}
			value, err := attrs.Metadata.Get(store, metadataKey.Bytes())
			require.NoError(t, err)
			if tc.reject {
				var rejected *domain.ErrEphemeralAccountUnfunded
				require.ErrorAs(t, result.Error, &rejected)
				require.Equal(t, ledger, rejected.Ledger)
				require.Equal(t, address, rejected.Account)
				require.True(t, result.AuditEntryWritten)
				require.Empty(t, result.Logs)
				require.Nil(t, value)
				require.Equal(t, before, readBusinessProjections(t, store, attrs), "reject the entire proposal before publishing business mutations")
				audits := listAuditEntries(t, store, 0)
				details := audits[len(audits)-1].GetFailure().GetDetails()
				require.Equal(t, commonpb.ErrorReason_ERROR_REASON_EPHEMERAL_ACCOUNT_UNFUNDED, commonpb.FailureDetailsReason(details))
				require.Equal(t, map[string]string{"ledger": ledger, "account": address}, commonpb.FailureDetailsFacts(details))
				// A corrected funding request must succeed after rejection, without stale metadata.
				require.NoError(t, apply(fund()).Error)
				require.NoError(t, apply(ephemeralMetadataOrder(ledger, address)).Error)
			} else {
				require.NoError(t, result.Error)
				if tc.mode == "drain" {
					require.Nil(t, value)
				} else {
					require.Equal(t, "alice", value.GetStringValue())
				}
			}
		})
	}
}

func TestEphemeralMetadataFailureReplay(t *testing.T) {
	t.Parallel()
	const ledger, address = "frozen-metadata", "holds:a"
	machine, store, _ := newTestMachine(t)
	setup, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1,
		createLedgerOrderWithAccountTypes(ledger, map[string]*commonpb.AccountType{
			"holds": {Pattern: "holds:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		}))))
	require.NoError(t, err)
	require.NoError(t, setup.Results[0].Error)
	proposal := makeProposal(2, ephemeralMetadataOrder(ledger, "holds:z"), ephemeralMetadataOrder(ledger, address))
	proposal.Idempotency = &commonpb.Idempotency{Key: "unfunded-metadata"}
	rejected, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	var unfunded *domain.ErrEphemeralAccountUnfunded
	require.ErrorAs(t, rejected.Results[0].Error, &unfunded)
	require.Equal(t, "holds:z", unfunded.Account, "the first failing operation determines the error")
	funded, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 3, makeProposal(3,
		createTransactionOrder(ledger, true, newPosting("world", address, "USD", 10)))))
	require.NoError(t, err)
	require.NoError(t, funded.Results[0].Error)
	replay := proposal.CloneVT()
	replay.Id = 4
	replay.Date = &commonpb.Timestamp{Data: 1700000004}
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 4, replay))
	require.NoError(t, err)
	require.True(t, result.Results[0].Replayed)
	require.False(t, result.Results[0].AuditEntryWritten)
	var failure domain.SerializableError
	require.ErrorAs(t, result.Results[0].Error, &failure)
	require.Equal(t, domain.ErrReasonEphemeralAccountUnfunded, failure.Reason())
	require.True(t, proto.Equal(unfunded.FailureDetails(), failure.FailureDetails()))
}
