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

	for _, firstCreated := range []bool{false, true} {
		name := "first create conflicts"
		if firstCreated {
			name = "preserves earlier successful create"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ledger := &ledgerv1alpha1.Ledger{}
			ledger.Spec.Name = "L"
			ledger.UID = "resource-uid"
			ledger.Spec.Indexes = &ledgerv1alpha1.LedgerIndexesSpec{Transaction: []string{"timestamp"}}
			if firstCreated {
				ledger.Spec.Indexes.Transaction = []string{"reference", "timestamp"}
			}

			conflict := errors.New("ledgerctl indexes: index already exists: tx_builtin:TX_BUILTIN_INDEX_TIMESTAMP")
			var commands [][]string
			synced, err := reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
				args := invocation.Args
				commands = append(commands, args)
				if args[1] == "list" {
					return "[]", nil
				}
				if slices.Contains(args, "reference") {
					return "", nil
				}

				return "", conflict
			})
			require.ErrorIs(t, err, conflict)
			require.False(t, synced)
			if firstCreated {
				require.Equal(t, []string{"reference"}, ledger.Status.AppliedIndexes)
				require.Len(t, commands, 4)
			} else {
				require.Empty(t, ledger.Status.AppliedIndexes)
				require.Len(t, commands, 3)
			}

			// The next reconciliation observes the externally created index and
			// converges without retrying creation or claiming it as owned.
			commands = nil
			synced, err = reconcileIndexesWithExec(t.Context(), ledger, func(invocation ledgerctlInvocation) (string, error) {
				args := invocation.Args
				commands = append(commands, args)
				require.Equal(t, []string{"indexes", "list", "--ledger", "L", "--json"}, args[:5])
				if slices.Contains(args, "--creation-key-prefix") {
					require.Equal(t, "ledger-operator/index/resource-uid/", args[6])
					if firstCreated {
						return `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`, nil
					}

					return "[]", nil
				}

				return `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_TIMESTAMP"}}, {"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`, nil
			})
			require.NoError(t, err)
			require.True(t, synced)
			require.Len(t, commands, 2)
			require.NotContains(t, ledger.Status.AppliedIndexes, "timestamp")
		})
	}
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

func TestReconcileIndexesAuditFailureDoesNotUseStaleStatus(t *testing.T) {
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
				require.Equal(t, "list", args[1], "audit failure must never permit a drop")
				if slices.Contains(args, "--creation-key-prefix") {
					if malformed {
						return "broken-json", nil
					}

					return "", errors.New("audit unavailable")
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
	ledger := newLedger("test", "default", "cluster", "--creation-key-prefix")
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
		{[]string{"indexes", "list"}, []string{"ledger:ReadIndexes", "ledger:ReadAudit"}, `[{"id":{"txBuiltin":"TX_BUILTIN_INDEX_REFERENCE"}}]`},
		{[]string{"ledgers", "get-schema"}, []string{"ledger:ReadAccount"}, `{}`},
		{[]string{"ledgers", "set-metadata-type"}, []string{"ledger:WriteMetadata"}, ""},
		{[]string{"indexes", "create"}, []string{"ledger:WriteIndexes"}, ""},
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
			require.Equal(t, []string{"indexes", "list", "--ledger", ledger.Spec.Name, "--json"}, invocation.Args)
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
		{"ledger:ReadLedger", "ledger:ReadOps", "ledger:ReadAudit"},
		{"ledger:WriteLedger"},
		{"ledger:WriteLedger"},
		{"ledger:WriteLedger"},
	}
	current := [][]string{
		{"ledger:ReadIndexes"},
		{"ledger:ReadIndexes", "ledger:ReadAudit"},
		{"ledger:WriteIndexes"},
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
				"", "", "",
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

			// List, attribute, create timestamp, drop reference.
			_, err := reconciler.reconcileIndexes(t.Context(), ledger, cluster, 8888)
			require.NoError(t, err)
			invocation, err := reconciler.buildCreateInvocation(t.Context(), ledger)
			require.NoError(t, err)
			require.NoError(t, reconciler.ledgerctlExec(t.Context(), cluster, 8888, invocation))
			require.Equal(t, tc.want, got)
		})
	}
}
