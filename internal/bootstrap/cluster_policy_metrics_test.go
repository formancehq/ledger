package bootstrap

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/fx"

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
	desired := desiredClusterPolicy(cfg, nil)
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

func TestClusterPolicyMetricsLifecycleCollectsLocalState(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		delta             int64
		active            bool
		technicalMismatch bool
		status            int64
	}{
		{name: "matching follower", status: policyMatched},
		{name: "stale desired follower", delta: 1, status: policyStale},
		{name: "active technical settings match", active: true, status: policyMatched},
		{name: "active technical settings conflict", active: true, technicalMismatch: true, status: policyConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := newReconcilerTestStore(t)
			cfg := validBaseConfig()
			cfg.ClusterPolicyRevision = 3
			if tc.active {
				cfg.BloomConfig = &commonpb.ClusterConfig{}
			}
			applied := desiredClusterPolicy(cfg, nil)
			applied.Revision = uint64(int64(applied.GetRevision()) + tc.delta)
			if tc.active {
				cfg.RaftConfig.SetDefaults()
				technical := cfg.BloomConfig.CloneVT()
				technical.RotationThreshold = cfg.RaftConfig.RotationThreshold
				if tc.technicalMismatch {
					technical.RotationThreshold++
				}
				applied.SetTechnicalConfig(technical)
				applied.CapabilityActivations = []*commonpb.CapabilityActivation{{Id: commonpb.UnifiedClusterConfigCapabilityID, Active: true}}
			}
			batch := store.OpenWriteSession()
			require.NoError(t, state.SaveClusterPolicy(batch, applied))
			require.NoError(t, batch.Commit())

			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			app := fx.New(fx.NopLogger,
				fx.Supply(store, cfg),
				fx.Provide(func() metric.MeterProvider { return provider }),
				fx.Invoke(registerClusterPolicyMetricsLifecycle),
			)
			require.NoError(t, app.Err())
			require.NoError(t, app.Start(t.Context()))
			t.Cleanup(func() { require.NoError(t, app.Stop(context.Background())) })

			var collected metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &collected))
			values := make(map[string]int64)
			for _, scope := range collected.ScopeMetrics {
				for _, instrument := range scope.Metrics {
					gauge, ok := instrument.Data.(metricdata.Gauge[int64])
					require.True(t, ok, "metric %s must be an int64 gauge", instrument.Name)
					require.Len(t, gauge.DataPoints, 1)
					values[instrument.Name] = gauge.DataPoints[0].Value
				}
			}
			require.Equal(t, map[string]int64{
				"cluster.policy.desired_revision": 3,
				"cluster.policy.applied_revision": int64(applied.GetRevision()),
				"cluster.policy.status":           tc.status,
			}, values)
		})
	}
}

func TestClusterPolicyObservationAfterRestart(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	cfg := validBaseConfig()
	cfg.ClusterPolicyRevision = 3
	desired := desiredClusterPolicy(cfg, nil)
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
