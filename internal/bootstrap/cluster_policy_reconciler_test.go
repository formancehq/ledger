package bootstrap

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type fakeAdmission struct {
	mu         sync.Mutex
	calls      int
	err        error
	lastPolicy *commonpb.ClusterPolicy
}

func (f *fakeAdmission) Admit(_ context.Context, _ *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++

	return nil, f.err
}

func (f *fakeAdmission) AdmitClusterPolicy(_ context.Context, policy *commonpb.ClusterPolicy) (*domain.ApplyResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastPolicy = policy.CloneVT()

	return nil, f.err
}

func (f *fakeAdmission) Barrier(_ context.Context) (uint64, error) { return 0, nil }

func (f *fakeAdmission) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.calls
}

func newReconcilerTestStore(t *testing.T) *dal.Store {
	t.Helper()

	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")

	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close() })

	return store
}

func TestReconcileClusterPolicy(t *testing.T) {
	t.Parallel()

	t.Run("skips when not leader", func(t *testing.T) {
		t.Parallel()

		admission := &fakeAdmission{}
		reconcileClusterPolicy(context.Background(), admission, newReconcilerTestStore(t), validBaseConfig(),
			func() bool { return false }, logging.Testing())

		require.Zero(t, admission.callCount(), "a non-leader must not propose")
	})

	t.Run("proposes when no policy is committed", func(t *testing.T) {
		t.Parallel()

		admission := &fakeAdmission{}
		reconcileClusterPolicy(context.Background(), admission, newReconcilerTestStore(t), validBaseConfig(),
			func() bool { return true }, logging.Testing())

		require.Equal(t, 1, admission.callCount(), "a leader with no committed policy must propose")
	})

	t.Run("no-op when the desired revision is already applied", func(t *testing.T) {
		t.Parallel()

		store := newReconcilerTestStore(t)
		cfg := validBaseConfig()

		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
			Revision:             cfg.ClusterPolicyRevision,
			IdempotencyTtlMicros: uint64(cfg.IdempotencyTTL.Microseconds()),
			QueryCheckpointLimit: cfg.QueryCheckpointLimit,
		}))
		require.NoError(t, batch.Commit())

		admission := &fakeAdmission{}
		reconcileClusterPolicy(context.Background(), admission, store, cfg, func() bool { return true }, logging.Testing())

		require.Zero(t, admission.callCount(), "an already-applied revision must not be re-proposed")
	})

	t.Run("no re-propose on same revision with a different payload", func(t *testing.T) {
		t.Parallel()

		store := newReconcilerTestStore(t)
		cfg := validBaseConfig()

		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
			Revision:             cfg.ClusterPolicyRevision,
			QueryCheckpointLimit: cfg.QueryCheckpointLimit + 1,
		}))
		require.NoError(t, batch.Commit())

		admission := &fakeAdmission{}
		reconcileClusterPolicy(context.Background(), admission, store, cfg, func() bool { return true }, logging.Testing())

		require.Zero(t, admission.callCount(), "a same-revision/different-payload conflict must not be re-proposed")
	})

	t.Run("no propose when a newer revision is already applied", func(t *testing.T) {
		t.Parallel()

		store := newReconcilerTestStore(t)
		cfg := validBaseConfig()

		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
			Revision:                    cfg.ClusterPolicyRevision + 1,
			IdempotencyTtlMicros:        uint64(cfg.IdempotencyTTL.Microseconds()),
			QueryCheckpointLimit:        cfg.QueryCheckpointLimit,
			MetadataMaxEntriesPerEntity: cfg.MetadataMaxEntriesPerEntity,
			MetadataMaxKeyBytes:         cfg.MetadataMaxKeyBytes,
			MetadataMaxValueBytes:       cfg.MetadataMaxValueBytes,
			MetadataMaxEntityBytes:      cfg.MetadataMaxEntityBytes,
			MetadataMaxCommandBytes:     cfg.MetadataMaxCommandBytes,
		}))
		require.NoError(t, batch.Commit())

		admission := &fakeAdmission{}
		reconcileClusterPolicy(context.Background(), admission, store, cfg, func() bool { return true }, logging.Testing())

		require.Zero(t, admission.callCount(), "a newer applied revision must not be overwritten")
	})

	t.Run("rejects a newer revision with a configuration conflict", func(t *testing.T) {
		t.Parallel()

		store := newReconcilerTestStore(t)
		cfg := validBaseConfig()
		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
			Revision:             cfg.ClusterPolicyRevision + 1,
			QueryCheckpointLimit: cfg.QueryCheckpointLimit + 1,
		}))
		require.NoError(t, batch.Commit())

		admission := &fakeAdmission{}
		reconcileClusterPolicy(context.Background(), admission, store, cfg, func() bool { return true }, logging.Testing())

		require.Zero(t, admission.callCount(), "a newer conflicting configuration must not be re-proposed")
	})

	t.Run("does not replace a same-revision configuration conflict with a capability bump", func(t *testing.T) {
		t.Parallel()

		store := newReconcilerTestStore(t)
		cfg := validBaseConfig()
		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
			Revision:             cfg.ClusterPolicyRevision,
			QueryCheckpointLimit: cfg.QueryCheckpointLimit + 1,
		}))
		require.NoError(t, batch.Commit())

		admission := &fakeAdmission{}
		reconcileClusterPolicy(context.Background(), admission, store, cfg, func() bool { return true }, logging.Testing())

		require.Zero(t, admission.callCount(), "same-revision configuration conflicts must remain rejected")
	})

	t.Run("preserves committed capability activations on a revision bump", func(t *testing.T) {
		t.Parallel()

		store := newReconcilerTestStore(t)
		cfg := validBaseConfig()
		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
			Revision: cfg.ClusterPolicyRevision - 1,
			CapabilityActivations: []*commonpb.CapabilityActivation{{
				Id: 7, Active: true,
			}},
		}))
		require.NoError(t, batch.Commit())

		admission := &fakeAdmission{}
		reconcileClusterPolicy(context.Background(), admission, store, cfg, func() bool { return true }, logging.Testing())

		require.Equal(t, 1, admission.callCount())
		require.Equal(t, []*commonpb.CapabilityActivation{{Id: 7, Active: true}}, admission.lastPolicy.GetCapabilityActivations())
	})

	t.Run("activates mirror promotion after a revision bump", func(t *testing.T) {
		t.Parallel()
		store := newReconcilerTestStore(t)
		cfg := validBaseConfig()
		cfg.ActivateMirrorPromotionCatchUp = true
		cfg.ClusterPolicyRevision++
		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
			Revision:              cfg.ClusterPolicyRevision - 1,
			CapabilityActivations: []*commonpb.CapabilityActivation{{Id: 7, Active: true}},
		}))
		require.NoError(t, batch.Commit())

		admission := &fakeAdmission{}
		reconcileClusterPolicy(t.Context(), admission, store, cfg, func() bool { return true }, logging.Testing())

		require.Equal(t, 1, admission.callCount())
		require.Equal(t, cfg.ClusterPolicyRevision, admission.lastPolicy.GetRevision())
		require.Equal(t, []*commonpb.CapabilityActivation{
			{Id: 7, Active: true},
			{Id: uint32(capabilities.MirrorPromotionCatchUp), Active: true},
		}, admission.lastPolicy.GetCapabilityActivations())
	})

	t.Run("does not activate without a revision bump", func(t *testing.T) {
		t.Parallel()
		store := newReconcilerTestStore(t)
		cfg := validBaseConfig()
		cfg.ActivateMirrorPromotionCatchUp = true
		batch := store.OpenWriteSession()
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
			Revision: cfg.ClusterPolicyRevision,
		}))
		require.NoError(t, batch.Commit())

		admission := &fakeAdmission{}
		reconcileClusterPolicy(t.Context(), admission, store, cfg, func() bool { return true }, logging.Testing())
		require.Zero(t, admission.callCount())
	})
}

func TestUnifiedClusterPolicyRetriesAndFencesStaleLeader(t *testing.T) {
	t.Parallel()
	store := newReconcilerTestStore(t)
	cfg := validBaseConfig()
	cfg.ClusterPolicyRevision = 3
	cfg.BloomConfig = &commonpb.ClusterConfig{}
	cfg.RaftConfig.RotationThreshold = 500
	applied := &commonpb.ClusterPolicy{
		Revision: 2, IdempotencyTtlMicros: uint64(cfg.IdempotencyTTL.Microseconds()),
		QueryCheckpointLimit:   cfg.QueryCheckpointLimit,
		TechnicalConfigPresent: true, RotationThreshold: 1000,
		CapabilityActivations: []*commonpb.CapabilityActivation{{Id: commonpb.UnifiedClusterConfigCapabilityID, Active: true}},
	}
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveClusterPolicy(batch, applied))
	require.NoError(t, batch.Commit())

	admission := &fakeAdmission{err: errors.New("leadership changed")}
	reconcileClusterPolicy(t.Context(), admission, store, cfg, func() bool { return true }, logging.Testing())
	require.Equal(t, 1, admission.callCount())
	require.Equal(t, uint64(500), admission.lastPolicy.GetRotationThreshold())
	committed, err := query.ReadClusterPolicy(store)
	require.NoError(t, err)
	require.Equal(t, uint64(2), committed.GetRevision(), "failed proposal must leave the committed revision unchanged")

	admission.err = nil
	reconcileClusterPolicy(t.Context(), admission, store, cfg, func() bool { return true }, logging.Testing())
	require.Equal(t, 2, admission.callCount(), "next tick retries after a lost proposal")
	newPolicy := admission.lastPolicy.CloneVT()
	batch = store.OpenWriteSession()
	require.NoError(t, state.SaveClusterPolicy(batch, newPolicy))
	require.NoError(t, batch.Commit())

	stale := cfg
	stale.ClusterPolicyRevision = 2
	stale.RaftConfig.RotationThreshold = 1000
	other := &fakeAdmission{}
	reconcileClusterPolicy(t.Context(), other, store, stale, func() bool { return true }, logging.Testing())
	require.Zero(t, other.callCount(), "old leader must not revert a newer committed revision")
}

func TestUnifiedClusterPolicyConcurrentReconciliationDoesNotMutateDesiredConfig(t *testing.T) {
	t.Parallel()
	store := newReconcilerTestStore(t)
	cfg := validBaseConfig()
	cfg.ClusterPolicyRevision = 2
	cfg.BloomConfig = &commonpb.ClusterConfig{}
	cfg.RaftConfig.RotationThreshold = 500
	applied := &commonpb.ClusterPolicy{
		Revision: 1, TechnicalConfigPresent: true, RotationThreshold: 1000,
		CapabilityActivations: []*commonpb.CapabilityActivation{{Id: commonpb.UnifiedClusterConfigCapabilityID, Active: true}},
	}
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveClusterPolicy(batch, applied))
	require.NoError(t, batch.Commit())

	admission := &fakeAdmission{}
	var workers sync.WaitGroup
	for range 12 {
		workers.Go(func() {
			reconcileClusterPolicy(t.Context(), admission, store, cfg, func() bool { return true }, logging.Testing())
		})
	}
	workers.Wait()
	require.Equal(t, 12, admission.callCount())
	require.Equal(t, uint64(500), admission.lastPolicy.GetRotationThreshold())
	require.Zero(t, cfg.BloomConfig.GetRotationThreshold(), "shared desired Bloom config must remain unchanged")
}

func TestLegacyBackupHistoryLimitMatchesDefaultConfiguration(t *testing.T) {
	t.Parallel()
	legacy := &commonpb.ClusterPolicy{Revision: 1, QueryCheckpointLimit: 10}
	configured := legacy.CloneVT()
	configured.BackupHistoryLimit = 100
	require.True(t, sameClusterPolicyConfiguration(legacy, configured))
	configured.BackupHistoryLimit = 200
	require.False(t, sameClusterPolicyConfiguration(legacy, configured))
}
