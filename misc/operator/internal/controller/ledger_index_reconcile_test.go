package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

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
	_, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		args := invocation.Args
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
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		args := invocation.Args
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
	_, err := reconcileIndexesWithExec(t.Context(), ledger, func(ledgerctlInvocation) (string, error) {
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
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		args := invocation.Args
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
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		args := invocation.Args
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
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		args := invocation.Args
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
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		args := invocation.Args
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

func TestReconcileIndexesInvalidOwnershipReadDoesNotUseStaleStatus(t *testing.T) {
	t.Parallel()
	for _, malformed := range []bool{false, true} {
		t.Run(map[bool]string{false: "read error", true: "malformed response"}[malformed], func(t *testing.T) {
			t.Parallel()
			ledger := &ledgerv1alpha1.Ledger{}
			ledger.UID = "resource-uid"
			ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{}
			ledger.Status.AppliedIndexes = []string{"reference"}
			calls := 0
			_, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
				args := invocation.Args
				calls++
				require.Equal(t, "list", args[1], "ownership read failure must never permit a drop")
				if slices.Contains(args, "--controller-id") {
					if malformed {
						return "broken-json", nil
					}

					return "", errors.New("registry unavailable")
				}

				return `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`, nil
			})
			require.Error(t, err)
			require.Equal(t, 2, calls)
			require.Empty(t, ledger.Status.AppliedIndexes)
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
		_, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
			args := invocation.Args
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

// Exercise the real reconciliation builders. A flag-shaped ledger name must
// not add audit scope to the first list, and every later operation must carry
// precisely the grants required by its RPCs.
func TestReconcileIndexesDeclaresOperationScopes(t *testing.T) {
	t.Parallel()
	ledger := newLedger("test", "default", "cluster", "--controller-id")
	ledger.UID = "resource-uid"
	ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{
		Metadata: []ledgerv1alpha1.MetadataIndexSpec{{Target: "transaction", Key: "external:id", Type: "string"}},
	}
	steps := []struct {
		command []string
		scopes  []string
		output  string
	}{
		{[]string{"indexes", "list"}, []string{"ledger:ReadIndexes"}, `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`},
		{[]string{"indexes", "list"}, []string{"ledger:ReadIndexes"}, `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`},
		{[]string{"ledgers", "get-schema"}, []string{"ledger:ReadAccount"}, `{}`},
		{[]string{"ledgers", "set-metadata-type"}, []string{"ledger:WriteMetadata"}, ""},
		{[]string{"indexes", "create"}, []string{"ledger:WriteIndexes"}, ""},
		{[]string{"indexes", "list"}, []string{"ledger:ReadIndexes"}, `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`},
		{[]string{"indexes", "list"}, []string{"ledger:ReadIndexes"}, `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`},
		{[]string{"indexes", "drop"}, []string{"ledger:WriteIndexes"}, ""},
	}
	calls := 0
	synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
		require.Less(t, calls, len(steps))
		step := steps[calls]
		require.Equal(t, step.command, invocation.Args[:2])
		require.Equal(t, step.scopes, invocation.Scopes)
		command := mustLedgerctlCommand(t, "addr:8888", tlsModeDisabled, invocation)
		require.Equal(t, step.scopes, tokenScopes(t, command[2]))
		if calls == 0 {
			require.Equal(t, []string{"indexes", "list", "--ledger", ledger.Spec.Name, "--json", "--consistency", "linearizable"}, invocation.Args)
		}
		calls++

		return step.output, nil
	})
	require.NoError(t, err)
	require.False(t, synced)
	require.Equal(t, len(steps), calls)
}

// The token must carry exactly the grants that the running release checks.
// RC.5 checks index RPCs with the ledger and ops scopes, RC.6 with the index
// scopes, and neither accepts the other set.
func TestIndexOperationScopesFollowRunningRelease(t *testing.T) {
	t.Parallel()
	preIndex := [][]string{
		{"ledger:ReadLedger", "ledger:ReadOps"},
		{"ledger:ReadLedger", "ledger:ReadOps"},
		{"ledger:WriteLedger"},
		{"ledger:ReadLedger", "ledger:ReadOps"},
		{"ledger:ReadLedger", "ledger:ReadOps"},
		{"ledger:WriteLedger"},
		{"ledger:WriteLedger"},
	}
	current := [][]string{
		{"ledger:ReadIndexes"},
		{"ledger:ReadIndexes"},
		{"ledger:WriteIndexes"},
		{"ledger:ReadIndexes"},
		{"ledger:ReadIndexes"},
		{"ledger:WriteIndexes"},
		{"ledger:WriteLedger", "ledger:WriteIndexes"},
	}
	for _, tc := range []struct {
		image string
		want  [][]string
	}{
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.5", preIndex},
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.6", current},
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.7", current},
		{"ghcr.io/formancehq/ledger:v3.0.0", current},
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.5.dev.12.gabcdef0", current},
		{"ghcr.io/formancehq/ledger:latest", current},
		{"ghcr.io/formancehq/ledger@sha256:abc", current},
	} {
		t.Run(tc.image, func(t *testing.T) {
			t.Parallel()
			cluster, sts := scaleDownOwnershipFixture()
			sts.Spec.Template.Spec.Containers = []corev1.Container{{Name: ledgerContainer, Image: tc.image}}
			outputs := []string{
				`[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`,
				`[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`,
				"",
				`[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`,
				`[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`,
				"", "",
			}
			var got [][]string
			reconciler := &LedgerReconciler{
				Client:    fake.NewClientBuilder().WithScheme(ownershipTestScheme(t)).WithObjects(sts).Build(),
				Clientset: k8sfake.NewClientset(ownedPod(sts, 0)),
				exec: func(_ context.Context, _ *rest.Config, _ kubernetes.Interface, _, _, _ string, command []string) (*execResult, error) {
					require.Less(t, len(got), len(outputs))
					got = append(got, tokenScopes(t, command[2]))
					if tc.image == "ghcr.io/formancehq/ledger:v3.0.0-rc.5" {
						requireTokenScopesWithin(t, command[2], rc5OperatorCredentialScopes)
					}

					return &execResult{Stdout: outputs[len(got)-1]}, nil
				},
			}
			ledger := newLedger("test", cluster.Namespace, cluster.Name, "orders")
			ledger.UID = "resource-uid"
			ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"timestamp"}}

			// List, attribute, create timestamp, refresh ownership, then drop reference.
			_, err := reconciler.reconcileIndexes(t.Context(), ledger, cluster, 8888)
			require.NoError(t, err)
			invocation, err := reconciler.buildCreateInvocation(t.Context(), ledger)
			require.NoError(t, err)
			require.NoError(t, reconciler.ledgerctlExec(t.Context(), cluster, 8888, invocation))
			require.Equal(t, tc.want, got)
		})
	}
}
