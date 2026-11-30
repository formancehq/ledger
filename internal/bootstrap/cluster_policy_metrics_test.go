package bootstrap

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestClusterPolicyObservation(t *testing.T) {
	t.Parallel()
	cfg := validBaseConfig()
	cfg.ClusterPolicyRevision = 3
	desired := desiredClusterPolicy(cfg)
	match := desired.CloneVT()
	newer := desired.CloneVT()
	newer.Revision++
	older := desired.CloneVT()
	older.Revision--
	conflict := desired.CloneVT()
	conflict.IdempotencyTtlMicros++
	activation := desired.CloneVT()
	activation.CapabilityActivations = []*commonpb.CapabilityActivation{{Id: 7, Active: true}}
	for _, tc := range []struct {
		name   string
		policy *commonpb.ClusterPolicy
		err    error
		want   int64
	}{
		{"applied", match, nil, policyMatched},
		{"newer applied", newer, nil, policyStale},
		{"older applied", older, nil, policyPending},
		{"same revision different payload", conflict, nil, policyConflict},
		{"capability activation independent", activation, nil, policyMatched},
		{"no applied policy", nil, nil, policyAbsent},
		{"read failure", nil, errors.New("store unavailable"), policyReadError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, clusterPolicyObservation(desired, tc.policy, tc.err))
		})
	}
}

func TestClusterPolicyObservationAfterRestart(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	cfg := validBaseConfig()
	cfg.ClusterPolicyRevision = 3
	desired := desiredClusterPolicy(cfg)
	store, err := dal.NewStore(directory, logging.Testing(), noop.Meter{}, dal.DefaultConfig())
	require.NoError(t, err)
	applied := desired.CloneVT()
	applied.Revision = 4
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveClusterPolicy(batch, applied))
	require.NoError(t, batch.Commit())
	require.NoError(t, store.SyncWAL())
	require.NoError(t, store.Close())

	store, err = dal.NewStore(directory, logging.Testing(), noop.Meter{}, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	recovered, err := query.ReadClusterPolicy(store)
	require.NoError(t, err)
	require.Equal(t, policyStale, clusterPolicyObservation(desired, recovered, nil),
		"a new leader or restarted node must not report a newer applied revision as healthy")
}
