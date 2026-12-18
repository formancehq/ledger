package indexes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestResolveMutationIndexScope(t *testing.T) {
	t.Parallel()

	cmd := NewCreateCommand()
	ledgerIndex, _, err := resolveMutationIndex(cmd, "timestamp", "payments")
	require.NoError(t, err)
	require.Equal(t, commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP, ledgerIndex.GetTxBuiltin())

	initial, err := ParseDefinition("timestamp")
	require.NoError(t, err)
	require.True(t, initial.EqualVT(ledgerIndex))

	auditIndex, _, err := resolveMutationIndex(cmd, "audit:timestamp", "")
	require.NoError(t, err)
	require.Equal(t, commonpb.AuditField_AUDIT_FIELD_TIMESTAMP, auditIndex.GetAudit())

	_, _, err = resolveMutationIndex(cmd, "timestamp", "")
	require.ErrorContains(t, err, "--ledger is required")
	_, _, err = resolveMutationIndex(cmd, "audit:timestamp", "payments")
	require.ErrorContains(t, err, "omit --ledger")
	_, err = ParseDefinition("audit:timestamp")
	require.ErrorContains(t, err, "audit indexes are bucket-scoped")
}

func TestIndexTypeOptionsResolve(t *testing.T) {
	t.Parallel()

	cmd := NewDropCommand()
	require.NoError(t, cmd.Flags().Set("target", "account"))
	require.NoError(t, cmd.Flags().Set("key", "external:id"))
	id, _, err := resolveMutationIndex(cmd, "metadata", "payments")
	require.NoError(t, err)
	initial, err := ParseDefinition("metadata:account:external:id")
	require.NoError(t, err)
	require.True(t, initial.EqualVT(id))

	for _, name := range mutationIndexTypeOptions() {
		if name == "metadata" {
			continue
		}
		id, _, err := resolveNamedIndex(name)
		require.NoError(t, err, "%s", name)
		require.NotNil(t, id)
	}
	require.NotContains(t, mutationIndexTypeOptions(), "audit:seq")
}
