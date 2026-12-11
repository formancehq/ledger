package controller

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

// A verifying server proves the postcondition itself, so the operator never
// trusts a status read: it would report a node absent while its learner
// addition is still pending.
func TestVerifiedRemovalUsesOnlyRemoveNodeResult(t *testing.T) {
	t.Parallel()

	for _, force := range []bool{false, true} {
		t.Run(map[bool]string{false: "consensus", true: "force"}[force], func(t *testing.T) {
			t.Parallel()

			var commands []string
			refused := errors.New("an unapplied configuration change targets this node")
			exec := ledgerctlExec(func(
				_ context.Context,
				_ *rest.Config,
				_ kubernetes.Interface,
				_, _, _ string,
				command []string,
			) (*execResult, error) {
				commands = append(commands, command[2])
				if len(commands) == 1 {
					return nil, refused
				}

				return &execResult{}, nil
			})

			err := removeNodeWithExec(
				context.Background(), nil, nil,
				"ns", "ledger-0", "ledger", "ledger-0:3068", "disabled", 3, force, true,
				exec,
			)
			require.ErrorIs(t, err, refused, "a refused removal must not be overridden by an absent status")

			require.NoError(t, removeNodeWithExec(
				context.Background(), nil, nil,
				"ns", "ledger-0", "ledger", "ledger-0:3068", "disabled", 3, force, true,
				exec,
			))
			require.Len(t, commands, 2, "no status read in verified mode")
			for _, command := range commands {
				require.Contains(t, command, "'cluster' 'remove-node' '3'")
				require.NotContains(t, command, "'cluster' 'status'")
			}
		})
	}
}

func TestPodVerifiesRemoval(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		image string
		want  bool
	}{
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.7", true},
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.8", true},
		{"ghcr.io/formancehq/ledger:v3.0.0", true},
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.7.dev.4.gabc123", true},
		// Only a published release proves the legacy NotFound behavior.
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.6", false},
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.5", false},
		// Any other image may run a verifying server and fails closed.
		{"ghcr.io/formancehq/ledger:v3.0.0-rc.6.dev.12.gabc123", true},
		{"ghcr.io/formancehq/ledger:latest", true},
		{"ghcr.io/formancehq/ledger:0123abc", true},
		{"ghcr.io/formancehq/ledger@sha256:0123", true},
		{"ghcr.io/formancehq/ledger", true},
	} {
		t.Run(tc.image, func(t *testing.T) {
			t.Parallel()

			clientset := fake.NewClientset(&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "ledger-0", Namespace: "ns"},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "ledger", Image: tc.image}}},
			})
			verified, err := podVerifiesRemoval(context.Background(), clientset, "ns", "ledger-0")
			require.NoError(t, err)
			require.Equal(t, tc.want, verified)
		})
	}

	_, err := podVerifiesRemoval(context.Background(), fake.NewClientset(), "ns", "ledger-0")
	require.Error(t, err, "an unreadable pod must not silently select the legacy check")
}
