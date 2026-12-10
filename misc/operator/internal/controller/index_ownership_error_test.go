package controller

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestAuditIndexUnavailableDefersOwnershipDependentDrops(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"AUDIT_DISABLED: timestamp index disabled", "INDEX_BUILDING: audit rebuilding", "creation audit 2 has incomplete order evidence"} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			ledger := newLedger("test", "default", "cluster", "L")
			ledger.UID = types.UID("resource-uid")
			ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
			ledger.Status.AppliedIndexes = []string{"reference"} // Stale status cannot authorize a drop.
			calls := 0
			synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
				calls++
				require.Equal(t, []string{"indexes", "list"}, args[:2])
				if calls == 1 {
					return `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L"}]`, nil
				}
				require.Equal(t, 2, calls, "no mutation can follow failed ownership recovery")

				return "", errors.New(reason)
			})
			require.False(t, synced)
			var evidenceErr *indexOwnershipError
			require.ErrorAs(t, err, &evidenceErr)
			require.ErrorContains(t, err, reason)
			require.ErrorContains(t, err, "dependent drops deferred")
			require.Empty(t, ledger.Status.AppliedIndexes)
			require.Equal(t, 2, calls)
			drops := 0
			_, err = reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
				if args[1] == "list" {
					return `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L"}]`, nil
				}
				require.Equal(t, "drop", args[1])
				drops++

				return "", nil
			})
			require.NoError(t, err)
			require.Equal(t, 1, drops, "restored evidence recovers ownership without old status")
		})
	}
}
