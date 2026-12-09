//go:build integration

package controller

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// TestClusterUpdateBackoffBudget replays the schedule that retry.RetryOnConflict
// walks (one attempt per step, a sleep between attempts) and checks that the
// retries keep going for the intended window instead of ending early.
func TestClusterUpdateBackoffBudget(t *testing.T) {
	t.Parallel()

	backoff := clusterUpdateBackoff
	attempts := 0
	var slept time.Duration
	for backoff.Steps > 0 {
		attempts++
		if backoff.Steps == 1 {
			break
		}
		slept += backoff.Step()
	}

	require.Equal(t, 100, attempts)
	require.GreaterOrEqual(t, slept, 4*time.Second)
}

// TestUpdateClusterRecoversFromRepeatedConflicts drives updateClusterWith
// through more conflicts than either earlier budget allowed (5 attempts with
// retry.DefaultRetry, about 11 with the capped backoff). Before each rejected
// attempt a concurrent writer bumps the stored Cluster, so only an attempt
// built from a fresh read can succeed.
func TestUpdateClusterRecoversFromRepeatedConflicts(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const conflicts = 30
		ctx := context.Background()
		key := client.ObjectKey{Namespace: "ns", Name: "conflicted"}
		initial := &ledgerv1alpha1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}

		attempts := 0
		seenVersions := map[string]bool{}
		c := fake.NewClientBuilder().WithScheme(ownershipTestScheme(t)).WithObjects(initial).
			WithInterceptorFuncs(interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				attempts++

				stored := &ledgerv1alpha1.Cluster{}
				require.NoError(t, c.Get(ctx, key, stored))
				require.Equal(t, stored.ResourceVersion, obj.GetResourceVersion(), "attempt %d must start from a fresh read", attempts)
				require.False(t, seenVersions[obj.GetResourceVersion()], "attempt %d reused resource version %s", attempts, obj.GetResourceVersion())
				seenVersions[obj.GetResourceVersion()] = true

				if attempts > conflicts {
					return c.Update(ctx, obj, opts...)
				}

				// A concurrent writer lands first and moves the resource version.
				if stored.Annotations == nil {
					stored.Annotations = map[string]string{}
				}
				stored.Annotations["concurrent-writes"] = strconv.Itoa(attempts)
				require.NoError(t, c.Update(ctx, stored))

				return apierrors.NewConflict(schema.GroupResource{Group: ledgerv1alpha1.GroupVersion.Group, Resource: "clusters"}, key.Name, nil)
			}}).Build()

		err := updateClusterWith(ctx, c, key, func(cluster *ledgerv1alpha1.Cluster) {
			if cluster.Labels == nil {
				cluster.Labels = map[string]string{}
			}
			cluster.Labels["updated"] = "true"
		})
		require.NoError(t, err)
		require.Equal(t, conflicts+1, attempts)

		final := &ledgerv1alpha1.Cluster{}
		require.NoError(t, c.Get(ctx, key, final))
		require.Equal(t, "true", final.Labels["updated"])
		require.Equal(t, strconv.Itoa(conflicts), final.Annotations["concurrent-writes"])
	})
}
