package bootstrap

import (
	"context"
	"fmt"
	"math"

	"go.opentelemetry.io/otel/metric"
	"go.uber.org/fx"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Policy observations use every node's own configured intent and committed
// local FSM view. They do not infer a policy revision from the Raft commit index:
// an entry at that index may still be waiting for apply, or be another command.
const (
	policyMatched int64 = iota
	policyPending
	policyStale
	policyConflict
	policyAbsent
	policyReadError
)

func clusterPolicyObservation(desired, applied *commonpb.ClusterPolicy, err error) int64 {
	if err != nil {
		return policyReadError
	}
	if applied == nil || applied.GetRevision() == 0 {
		return policyAbsent
	}
	if desired.GetRevision() > applied.GetRevision() {
		return policyPending
	}
	if desired.GetRevision() < applied.GetRevision() {
		return policyStale
	}
	if !sameClusterPolicyConfiguration(desired, applied) {
		return policyConflict
	}

	return policyMatched
}

func metricRevision(revision uint64) int64 {
	if revision > math.MaxInt64 {
		return math.MaxInt64
	}

	return int64(revision)
}

func registerClusterPolicyMetricsLifecycle(lc fx.Lifecycle, store *dal.Store, cfg Config, provider metric.MeterProvider) {
	registerMetricsLifecycle(lc, "cluster policy", func() (metric.Registration, error) {
		return registerClusterPolicyMetrics(store, cfg, provider.Meter("cluster"))
	})
}

func registerClusterPolicyMetrics(store *dal.Store, cfg Config, meter metric.Meter) (metric.Registration, error) {
	desiredGauge, err := meter.Int64ObservableGauge("cluster.policy.desired_revision", metric.WithUnit("{revision}"))
	if err != nil {
		return nil, fmt.Errorf("creating desired policy revision gauge: %w", err)
	}
	appliedGauge, err := meter.Int64ObservableGauge("cluster.policy.applied_revision", metric.WithUnit("{revision}"))
	if err != nil {
		return nil, fmt.Errorf("creating applied policy revision gauge: %w", err)
	}
	statusGauge, err := meter.Int64ObservableGauge("cluster.policy.status")
	if err != nil {
		return nil, fmt.Errorf("creating policy status gauge: %w", err)
	}

	return meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		observer.ObserveInt64(desiredGauge, metricRevision(cfg.ClusterPolicyRevision))
		applied, readErr := query.ReadClusterPolicy(store)
		desired := desiredClusterPolicy(cfg, applied)
		if readErr == nil && applied != nil {
			observer.ObserveInt64(appliedGauge, metricRevision(applied.GetRevision()))
		}
		observer.ObserveInt64(statusGauge, clusterPolicyObservation(desired, applied, readErr))

		return nil
	}, desiredGauge, appliedGauge, statusGauge)
}

// desiredClusterPolicy is shared by reconciliation and observation so that
// both compare the same operator-controlled fields across capability rollout.
func desiredClusterPolicy(cfg Config, applied *commonpb.ClusterPolicy) *commonpb.ClusterPolicy {
	desired := &commonpb.ClusterPolicy{
		Revision:                    cfg.ClusterPolicyRevision,
		IdempotencyTtlMicros:        uint64(cfg.IdempotencyTTL.Microseconds()), // #nosec G115 -- Config validation rejects negative idempotency TTLs before bootstrap.
		QueryCheckpointLimit:        cfg.QueryCheckpointLimit,
		BackupHistoryLimit:          cfg.BackupHistoryLimit,
		MetadataMaxEntriesPerEntity: cfg.MetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         cfg.MetadataMaxKeyBytes,
		MetadataMaxValueBytes:       cfg.MetadataMaxValueBytes,
		MetadataMaxEntityBytes:      cfg.MetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     cfg.MetadataMaxCommandBytes,
	}
	if applied != nil {
		desired.CapabilityActivations = make([]*commonpb.CapabilityActivation, 0, len(applied.GetCapabilityActivations()))
		for _, activation := range applied.GetCapabilityActivations() {
			if activation != nil {
				desired.CapabilityActivations = append(desired.CapabilityActivations, activation.CloneVT())
			}
		}
	}
	if cfg.ActivateMirrorPromotionCatchUp {
		found := false
		for _, activation := range desired.GetCapabilityActivations() {
			if activation.GetId() == uint32(capabilities.MirrorPromotionCatchUp) {
				activation.Active = true
				found = true

				break
			}
		}
		if !found {
			desired.CapabilityActivations = append(desired.CapabilityActivations, &commonpb.CapabilityActivation{
				Id: uint32(capabilities.MirrorPromotionCatchUp), Active: true,
			})
		}
	}
	// TODO(next RC): Remove this pre-activation omission only if the supported
	// rolling-upgrade matrix no longer includes voters that cannot read the
	// unified technical fields in a policy proposal.
	if capabilities.UnifiedClusterConfigActive(applied) {
		cfg.RaftConfig.SetDefaults()
		technical := cfg.BloomConfig.CloneVT()
		technical.RotationThreshold = cfg.RaftConfig.RotationThreshold
		desired.SetTechnicalConfig(technical)
	}

	return desired
}
