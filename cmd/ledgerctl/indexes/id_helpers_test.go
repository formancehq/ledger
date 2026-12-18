package indexes

import (
	"strings"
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
		cmd := NewCreateCommand()
		ledger := "payments"
		if strings.HasPrefix(name, "audit:") {
			ledger = ""
		}
		if strings.HasSuffix(name, ":metadata") {
			require.NoError(t, cmd.Flags().Set("key", "external:id"))
		}
		id, display, err := resolveMutationIndex(cmd, name, ledger)
		require.NoError(t, err, "%s", name)
		require.NotNil(t, id)
		require.Contains(t, display, name)
		if ledger != "" {
			initial, err := ParseDefinition(display)
			require.NoError(t, err)
			require.True(t, initial.EqualVT(id))
		}
	}
	require.NotContains(t, mutationIndexTypeOptions(), "audit:seq")
	require.NotContains(t, mutationIndexTypeOptions(), "timestamp")
}

func TestScopedMetadataFlagConflicts(t *testing.T) {
	t.Parallel()
	cmd := NewCreateCommand()
	require.NoError(t, cmd.Flags().Set("target", "account"))
	require.NoError(t, cmd.Flags().Set("key", "external:id"))
	_, _, err := resolveMutationIndex(cmd, "transaction:metadata", "payments")
	require.ErrorContains(t, err, "--target is already specified")

	cmd = NewDropCommand()
	require.NoError(t, cmd.Flags().Set("key", "other"))
	_, _, err = resolveMutationIndex(cmd, "account:metadata:external:id", "payments")
	require.ErrorContains(t, err, "--key is only valid")
}
