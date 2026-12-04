package check

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
)

func TestCheck_FragmentedFSMWritesPreserveAuditAndProjection(t *testing.T) {
	t.Parallel()

	const ledger = "ledger"
	type result struct {
		audit  []byte
		log    *commonpb.Log
		policy *commonpb.LedgerInfo
	}
	run := func(fragmented bool) (out result) {
		t.Helper()
		machine, store, attrs := newFSMPurgeMachine(t)
		recovery := state.NewRecovery(machine, store)
		if fragmented {
			// Start at the completed layout boundary on an empty store.
			// Recovery must choose the on-disk writer from that persisted schema.
			batch := store.OpenWriteSession()
			defer func() { require.NoError(t, batch.Cancel()) }()
			require.NoError(t, batch.PublishFragmentedStorage())
			require.NoError(t, state.SaveClusterPolicy(batch, machine.State.ClusterPolicy))
			require.NoError(t, batch.Commit())
			require.NoError(t, recovery.RecoverState())
		}

		create := createLedgerOrder(ledger)
		create.GetLedgerScoped().GetCreateLedger().AccountTypes = map[string]*commonpb.AccountType{
			"users": {Name: "users", Pattern: "users:{id}"},
		}
		create.GetLedgerScoped().GetCreateLedger().InitialSchema = []*commonpb.SetMetadataFieldTypeCommand{{
			TargetType: commonpb.TargetType_TARGET_TYPE_ACCOUNT, Key: "status", Type: commonpb.MetadataType_METADATA_TYPE_BOOL,
		}}
		applyFSMPurgeProposal(t, machine, store, attrs, 1, create)
		applyFSMPurgeProposal(t, machine, store, attrs, 2, &raftcmdpb.Order{
			Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger,
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "users"}},
				}},
			}},
		})
		publicKey := make([]byte, 32)
		applyFSMPurgeProposal(t, machine, store, attrs, 3, registerSigningKeyOrder("root", publicKey, ""))
		const descendants = 192
		for i := range descendants {
			key := fmt.Sprintf("child-%096d", i)
			applyFSMPurgeProposal(t, machine, store, attrs, uint64(i+4), registerSigningKeyOrder(key, publicKey, "root"))
		}
		applyFSMPurgeProposal(t, machine, store, attrs, descendants+4, revokeSigningKeyOrder("root", true))

		withAuditStreamReader(t, store, func(reader dal.PebbleReader) {
			var err error
			out.policy, err = query.GetLedgerByName(t.Context(), reader, ledger)
			require.NoError(t, err)
			require.Empty(t, out.policy.GetAccountTypes())
			require.Equal(t, commonpb.MetadataType_METADATA_TYPE_BOOL, out.policy.GetMetadataSchema().GetAccountFields()["status"].GetType())
			for _, projection := range []policyrecord.Projection{policyrecord.Canonical, policyrecord.Global} {
				key, err := policyrecord.OwnerKey(projection, ledger)
				require.NoError(t, err)
				raw, err := dal.GetValue(reader, key)
				require.NoError(t, err)
				_, split, err := policyrecord.Decode(raw)
				require.NoError(t, err)
				require.Equal(t, fragmented, split)
			}
			out.log, err = query.ReadLastLog(reader)
			require.NoError(t, err)
			require.Len(t, out.log.GetPayload().GetRevokeSigningKey().GetCascadedKeyIds(), descendants)
			raw, err := dal.GetValue(reader, logRowKey(out.log.GetSequence()))
			require.NoError(t, err)
			_, split, err := logrecord.DecodeSigningCascade(raw)
			require.NoError(t, err)
			require.Equal(t, fragmented, split)
			lastAudit, err := query.ReadLastAuditEntry(reader)
			require.NoError(t, err)
			out.audit = lastAudit.MarshalDeterministicVT(nil)
		})
		require.Empty(t, runFSMPurgeCheck(t, store, attrs))

		require.NoError(t, recovery.RestoreCacheFromStore())
		cached, _, err := machine.Registry.Ledgers.GetKey(domain.LedgerKey{Name: ledger})
		require.NoError(t, err)
		require.True(t, out.policy.EqualVT(cached), "cache recovery must keep the complete protobuf")

		return out
	}

	legacy, fragmented := run(false), run(true)
	require.Equal(t, legacy.audit, fragmented.audit)
	require.True(t, legacy.log.EqualVT(fragmented.log))
	require.True(t, legacy.policy.EqualVT(fragmented.policy))
}
