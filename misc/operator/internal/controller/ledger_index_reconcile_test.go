package controller

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestReconcileIndexesCreateConflictRelists(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.Spec.Name = "L"
	ledger.UID = "resource-uid"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference"}}
	conflict := errors.New("index already exists")
	calls := 0
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		calls++
		if args[1] == "list" {
			return "[]", nil
		}

		return "", conflict
	})
	require.ErrorIs(t, err, conflict)
	require.False(t, synced)
	require.Equal(t, 2, calls)
	synced, err = reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		require.Equal(t, []string{"indexes", "list", "--ledger", "L", "--json"}, args)

		return `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`, nil
	})
	require.NoError(t, err)
	require.True(t, synced)
	require.Equal(t, []string{"reference"}, ledger.Status.AppliedIndexes)
}

func TestReconcileIndexesRecordsPartialCreateBeforeConflict(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.Spec.Name = "L"
	ledger.UID = "resource-uid"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference", "timestamp"}}
	conflict := errors.New("index already exists")
	_, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		if args[1] == "list" {
			return "[]", nil
		}
		if args[1] == "create" && args[5] == "reference" {
			return "", nil
		}

		return "", conflict
	})
	require.ErrorIs(t, err, conflict)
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

func TestReconcileIndexesDropsExternalSupportedIndex(t *testing.T) {
	t.Parallel()
	ledger := &ledgerv1alpha1.Ledger{}
	ledger.Spec.Name = "L"
	ledger.UID = "resource-uid"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
	var commands [][]string
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		commands = append(commands, args)
		if args[1] == "list" {
			return `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}},{"id":{"txBuiltin":"TX_BUILTIN_INDEX_ID"}}]`, nil
		}

		return "", nil
	})
	require.NoError(t, err)
	require.False(t, synced)
	require.Len(t, commands, 2)
	require.Equal(t, []string{"indexes", "drop", "--ledger", "L", "--type", "reference"}, commands[1])
	require.Empty(t, ledger.Status.AppliedIndexes)
}

func TestReconcileIndexesListFailurePreventsDrop(t *testing.T) {
	t.Parallel()
	for name, response := range map[string]string{"read error": "", "malformed response": "broken-json"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ledger := &ledgerv1alpha1.Ledger{}
			ledger.Spec.Name = "L"
			ledger.UID = "resource-uid"
			ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
			calls := 0
			_, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
				calls++
				require.Equal(t, "list", args[1])
				if name == "read error" {
					return "", errors.New("registry unavailable")
				}

				return response, nil
			})
			require.Error(t, err)
			require.Equal(t, 1, calls)
		})
	}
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
