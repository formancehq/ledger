package controller

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestBuildCreateArgsIncludesInitialIndexes(t *testing.T) {
	t.Parallel()
	ledger := newLedger("test", "default", "cluster", "L")
	ledger.UID = types.UID("creation-uid")
	ledger.Generation = 3
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{
		Transaction: []string{"reference", "insertedAt"},
		Account:     []string{"asset"},
		Metadata:    []ledgerv1alpha1.MetadataIndexSpec{{Target: "transaction", Key: "external:id", Type: "string"}},
	}
	r := newTestLedgerReconciler()
	args, err := r.buildCreateArgs(t.Context(), ledger)
	require.NoError(t, err)
	require.Equal(t, []string{
		"ledgers", "create", "--index", "reference", "--index", "inserted-at", "--index", "account-asset",
		"--schema", "transaction:external:id:string", "--index", "metadata:transaction:external:id",
		"--index-controller-id", "creation-uid",
		"--idempotency-key", "operator-ledger-create:creation-uid:3:owner-v1",
		"--", "L",
	}, args)
	replay, err := r.buildCreateArgs(t.Context(), ledger)
	require.NoError(t, err)
	require.Equal(t, args, replay)
	ledger.Generation++
	next, err := r.buildCreateArgs(t.Context(), ledger)
	require.NoError(t, err)
	idempotencyKey := func(args []string) string {
		i := slices.Index(args, "--idempotency-key")
		require.GreaterOrEqual(t, i, 0)

		return args[i+1]
	}
	require.NotEqual(t, idempotencyKey(args), idempotencyKey(next))
}

func TestCreateLedgerOwnershipAfterLostResponse(t *testing.T) {
	t.Parallel()
	ledger := newLedger("test", "default", "cluster", "L")
	ledger.UID = types.UID("creation-uid")
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference", "timestamp"}}
	args, err := newTestLedgerReconciler().buildCreateArgs(t.Context(), ledger)
	require.NoError(t, err)
	attempts := 0
	exec := func(got ...string) error {
		attempts++
		require.Equal(t, args, got)
		if attempts == 1 {
			return context.DeadlineExceeded
		}

		return nil // The server replays the successful atomic creation for its key.
	}
	require.ErrorIs(t, createLedgerWithExec(ledger, args, exec), context.DeadlineExceeded)
	require.Empty(t, ledger.Status.AppliedIndexes)
	require.NoError(t, createLedgerWithExec(ledger, args, exec))
	require.Equal(t, 2, attempts)
	require.Equal(t, []string{"reference", "timestamp"}, ledger.Status.AppliedIndexes)

	// The CLI combines singleton and initial-batch audit evidence. A lost status
	// update must not prevent withdrawal of the original indexes.
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
	ledger.Status.AppliedIndexes = nil
	const indexes = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L"},{"id":{"txBuiltin":"TX_BUILTIN_INDEX_TIMESTAMP"},"ledger":"L"}]`
	var dropped []string
	_, err = reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		if args[1] == "list" {
			if slices.Contains(args, "--initial-creation-key-prefix") {
				require.Contains(t, args, "operator-ledger-create:creation-uid:")

				return indexes, nil
			}
			if slices.Contains(args, "--creation-key-prefix") {
				return "[]", nil // The initial batch is not a singleton creation.
			}

			return indexes, nil
		}
		dropped = append(dropped, args[len(args)-1])

		return "", nil
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"reference", "timestamp"}, dropped)
	require.Empty(t, ledger.Status.AppliedIndexes)
}

func TestCreateLedgerDoesNotClaimExternalIndexes(t *testing.T) {
	t.Parallel()
	ledger := newLedger("test", "default", "cluster", "L")
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference"}}
	err := createLedgerWithExec(ledger, nil, func(...string) error { return errors.New("ledger already exists") })
	require.Error(t, err)
	require.Empty(t, ledger.Status.AppliedIndexes)
}

func TestInitialIndexReplacementDuringAttributionIsNotDropped(t *testing.T) {
	t.Parallel()
	ledger := newLedger("test", "default", "cluster", "L")
	ledger.UID = types.UID("creation-uid")
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
	const index = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L"}]`
	attributionReads := 0
	_, err := reconcileIndexesWithExec(t.Context(), ledger, func(args ...string) (string, error) {
		if slices.Contains(args, "--creation-key-prefix") {
			attributionReads++
			if attributionReads == 1 {
				return index, nil
			}

			return "[]", nil
		}
		if args[1] == "list" {
			return index, nil
		}
		t.Fatal("an externally replaced index must not be dropped")

		return "", nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, attributionReads)
	require.Empty(t, ledger.Status.AppliedIndexes)
}
