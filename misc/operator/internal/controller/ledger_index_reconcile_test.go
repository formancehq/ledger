package controller

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestReconcileIndexes_CreateConflictDoesNotAdopt(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.Spec.Name = "L"
	ledger.UID = "resource-uid"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference", "timestamp"}}
	conflict := errors.New("index already exists")
	created := 0
	_, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		if args[1] == "list" {
			return "[]", nil
		}
		if slices.Contains(args, "reference") {
			created++

			return "", nil
		}

		return "", conflict
	})
	require.ErrorIs(t, err, conflict)
	require.Equal(t, 1, created)
	require.Equal(t, []string{"reference"}, ledger.Status.AppliedIndexes)

	// The conflict is external; only the earlier stamped creation is owned.
	const actual = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L","controllerId":"resource-uid"},{"id":{"txBuiltin":"TX_BUILTIN_INDEX_TIMESTAMP"},"ledger":"L"}]`
	const owned = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L","controllerId":"resource-uid"}]`
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		require.Equal(t, "list", args[1])
		if slices.Contains(args, "--controller-id") {
			return owned, nil
		}

		return actual, nil
	})
	require.ErrorContains(t, err, "ownership unavailable")
	require.False(t, synced)
	require.Equal(t, []string{"reference"}, ledger.Status.AppliedIndexes)
}

func TestReconcileIndexesRequiresUID(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
	_, err := reconcileIndexesWithExec(t.Context(), ledger, func(...string) (string, error) {
		t.Fatal("must not execute a command without a resource UID")

		return "", nil
	})
	require.EqualError(t, err, "index reconciliation requires a persisted Ledger UID")
}

func TestReconcileIndexesUsesStoredControllerIdentity(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.UID = "resource-uid"
	ledger.Spec.Name = "L"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference"}}
	const index = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L","controllerId":"resource-uid"}]`
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		if slices.Contains(args, "--controller-id") {
			ownerAt := slices.Index(args, "--controller-id")
			require.GreaterOrEqual(t, ownerAt, 0)
			require.Equal(t, "resource-uid", args[ownerAt+1])
		}

		return index, nil
	})
	require.NoError(t, err)
	require.True(t, synced)
	require.Equal(t, []string{"reference"}, ledger.Status.AppliedIndexes)
}

func TestReconcileIndexesDefersMutationForOldControllerCLI(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.UID = "resource-uid"
	ledger.Spec.Name = "L"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference"}}
	calls := 0
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		calls++
		require.Equal(t, "list", args[1])
		if slices.Contains(args, "--controller-id") {
			return "", errors.New("unknown flag: --controller-id")
		}

		return "[]", nil
	})
	require.NoError(t, err)
	require.False(t, synced)
	require.Equal(t, 2, calls)
}

func TestReconcileIndexesOwnerlessRowIsNotAdopted(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.UID = "resource-uid"
	ledger.Spec.Name = "L"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference"}}
	ledger.Status.AppliedIndexes = []string{"reference"} // stale status is not authority
	const actual = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L"}]`
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		require.Equal(t, "list", args[1])
		if slices.Contains(args, "--controller-id") {
			return "[]", nil
		}

		return actual, nil
	})
	require.ErrorContains(t, err, "ownership unavailable")
	require.False(t, synced)
	require.Empty(t, ledger.Status.AppliedIndexes)
}

func TestReconcileIndexesOldCLIKeepsOwnershipPending(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.UID = "resource-uid"
	ledger.Spec.Name = "L"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference"}}
	calls := 0
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		calls++
		require.Equal(t, "list", args[1])
		if slices.Contains(args, "--controller-id") {
			return "", errors.New("unknown flag: --controller-id")
		}

		return "[]", nil
	})
	require.NoError(t, err)
	require.False(t, synced)
	require.Equal(t, 2, calls)
	require.Empty(t, ledger.Status.AppliedIndexes)
}

func TestReconcileIndexesOwnerReadFailureDoesNotUseStaleStatus(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.UID = "resource-uid"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
	ledger.Status.AppliedIndexes = []string{"reference"}
	calls := 0
	_, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		calls++
		require.Equal(t, "list", args[1])
		if slices.Contains(args, "--controller-id") {
			return "", errors.New("registry unavailable")
		}

		return `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`, nil
	})
	require.EqualError(t, err, "registry unavailable")
	require.Equal(t, 2, calls)
	require.Empty(t, ledger.Status.AppliedIndexes)
}

func TestReconcileIndexesCreationAttemptsHaveDistinctKeys(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.UID = "resource-uid"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference", "timestamp"}}
	var keys []string
	for range 2 {
		_, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
			if args[1] == "list" {
				return "[]", nil
			}
			require.Equal(t, "create", args[1])
			require.Equal(t, "--idempotency-key", args[len(args)-2])
			key := args[len(args)-1]
			require.True(t, strings.HasPrefix(key, "ledger-operator/index/resource-uid/"))
			_, err := uuid.Parse(strings.TrimPrefix(key, "ledger-operator/index/resource-uid/"))
			require.NoError(t, err)
			require.NotContains(t, keys, key)
			keys = append(keys, key)

			return "", nil
		})
		require.NoError(t, err)
	}
	require.Len(t, keys, 4)
}
