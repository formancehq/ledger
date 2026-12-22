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
	argsInvocation, err := r.buildCreateInvocation(t.Context(), ledger)
	args := argsInvocation.Args
	require.NoError(t, err)
	require.Equal(t, []string{
		"ledgers", "create", "--index", "transaction:reference", "--index", "transaction:inserted-at", "--index", "account:asset",
		"--schema", "transaction:external:id:string", "--index", "transaction:metadata:external:id",
		"--index-controller-id", "creation-uid",
		"--idempotency-key", "operator-ledger-create:creation-uid:3",
		"--", "L",
	}, args)
	replayInvocation, err := r.buildCreateInvocation(t.Context(), ledger)
	replay := replayInvocation.Args
	require.NoError(t, err)
	require.Equal(t, args, replay)
	ledger.Generation++
	nextInvocation, err := r.buildCreateInvocation(t.Context(), ledger)
	next := nextInvocation.Args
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
	argsInvocation, err := newTestLedgerReconciler().buildCreateInvocation(t.Context(), ledger)
	require.NoError(t, err)
	attempts := 0
	exec := func(got ledgerctlInvocation) error {
		attempts++
		require.Equal(t, argsInvocation, got)
		if attempts == 1 {
			return context.DeadlineExceeded
		}

		return nil // The server replays the successful atomic creation for its key.
	}
	require.ErrorIs(t, createLedgerWithExec(ledger, argsInvocation, exec), context.DeadlineExceeded)
	require.Empty(t, ledger.Status.AppliedIndexes)
	require.NoError(t, createLedgerWithExec(ledger, argsInvocation, exec))
	require.Equal(t, 2, attempts)
	require.Equal(t, []string{"reference", "timestamp"}, ledger.Status.AppliedIndexes)

	// Registry owner identity survives the lost status observation.
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
	ledger.Status.AppliedIndexes = nil
	const indexes = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L","controllerId":"creation-uid"},{"id":{"txBuiltin":"TX_BUILTIN_INDEX_TIMESTAMP"},"ledger":"L","controllerId":"creation-uid"}]`
	var dropped []string
	_, err = reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		args := invocation.Args
		if args[1] == "list" {
			return indexes, nil
		}
		dropped = append(dropped, args[len(args)-1])

		return "", nil
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"transaction:reference", "transaction:timestamp"}, dropped)
	require.Empty(t, ledger.Status.AppliedIndexes)
}

func TestCreateLedgerDoesNotClaimExternalIndexes(t *testing.T) {
	t.Parallel()
	ledger := newLedger("test", "default", "cluster", "L")
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"reference"}}
	err := createLedgerWithExec(ledger, ledgerctlInvocation{}, func(ledgerctlInvocation) error { return errors.New("ledger already exists") })
	require.Error(t, err)
	require.Empty(t, ledger.Status.AppliedIndexes)
}

func TestInitialIndexReplacementDuringAttributionIsNotDropped(t *testing.T) {
	t.Parallel()
	ledger := newLedger("test", "default", "cluster", "L")
	ledger.UID = types.UID("creation-uid")
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
	const owned = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L","controllerId":"creation-uid"}]`
	const replacement = `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"},"ledger":"L"}]`
	ownerReads := 0
	_, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		args := invocation.Args
		if args[1] != "list" {
			t.Fatal("replacement must not be dropped")
		}
		if slices.Contains(args, "--controller-id") {
			ownerReads++
			if ownerReads == 1 {
				return owned, nil
			}

			return "[]", nil
		}
		if ownerReads == 0 {
			return owned, nil
		}

		return replacement, nil
	})
	require.NoError(t, err)
	require.Equal(t, 2, ownerReads)
	require.Empty(t, ledger.Status.AppliedIndexes)
}
