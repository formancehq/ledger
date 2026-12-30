package controller

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

func TestBuildPodTemplate_TerminationGracePeriodUnsetByDefault(t *testing.T) {
	t.Parallel()

	ls := &ledgerv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "n", Namespace: "default"},
	}

	tpl := buildPodTemplate(ls, "hash", nil, "")
	require.Nil(t, tpl.Spec.TerminationGracePeriodSeconds)
}

func TestBuildPodTemplate_TerminationGracePeriodFromSpec(t *testing.T) {
	t.Parallel()

	ls := &ledgerv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "n", Namespace: "default"},
		Spec: ledgerv1alpha1.ClusterSpec{
			TerminationGracePeriodSeconds: ptr.To[int64](600),
		},
	}

	tpl := buildPodTemplate(ls, "hash", nil, "")
	require.Equal(t, ptr.To[int64](600), tpl.Spec.TerminationGracePeriodSeconds)
	require.NotSame(t, ls.Spec.TerminationGracePeriodSeconds, tpl.Spec.TerminationGracePeriodSeconds)
}

// An omitted field must serialize exactly like a spec written before the
// field existed, so upgrading the operator does not roll existing Pods.
func TestComputeSpecHash_TerminationGracePeriod(t *testing.T) {
	t.Parallel()

	spec := &ledgerv1alpha1.ClusterSpec{HttpPort: 9000}
	data, err := json.Marshal(spec)
	require.NoError(t, err)
	require.NotContains(t, string(data), "terminationGracePeriodSeconds")

	before := computeSpecHash(spec)
	spec.TerminationGracePeriodSeconds = ptr.To[int64](600)
	require.NotEqual(t, before, computeSpecHash(spec))
}
