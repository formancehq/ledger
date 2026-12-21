package internal

import (
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func TestPatchClusterPolicyRaisesRevision(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		revision any
		want     int64
	}{
		{name: "defaulted revision", want: 2},
		{name: "explicit revision", revision: int64(7), want: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spec := map[string]any{
				"replicas": int64(3),
				"bloom":    map[string]any{"volumes": map[string]any{"expectedKeys": int64(1_000_000)}},
			}
			if tc.revision != nil {
				spec["clusterPolicyRevision"] = tc.revision
			}
			cluster := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "ledger.formance.com/v1alpha1",
				"kind":       "Cluster",
				"metadata":   map[string]any{"name": "ledger", "namespace": "default"},
				"spec":       spec,
			}}
			client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{ClusterGVR: "ClusterList"}, cluster)
			resource := client.Resource(ClusterGVR).Namespace("default")

			revision, err := PatchClusterPolicy(t.Context(), resource, "ledger", map[string]any{
				"bloom": map[string]any{"volumes": map[string]any{"fpRate": "0.05"}},
			})
			require.NoError(t, err)
			require.Equal(t, tc.want, revision)

			got, err := resource.Get(t.Context(), "ledger", metav1.GetOptions{})
			require.NoError(t, err)
			stored, found, err := UnstructuredNestedInt64(got.Object, "spec", "clusterPolicyRevision")
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, tc.want, stored)
			volumes, _, err := unstructured.NestedMap(got.Object, "spec", "bloom", "volumes")
			require.NoError(t, err)
			require.Equal(t, map[string]any{"expectedKeys": int64(1_000_000), "fpRate": "0.05"}, volumes, "the merge patch keeps sibling fields")
		})
	}
}
