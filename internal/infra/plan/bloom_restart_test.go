package plan

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestBloomRestartAfterAccountWritePreservesColdCreditAndMetadata(t *testing.T) {
	t.Parallel()
	logger := logging.Testing()
	mp := noop.NewMeterProvider()
	meter := mp.Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	attrs := attributes.New()
	cfg := &commonpb.ClusterConfig{
		RotationThreshold: 3,
		BloomVolumes:      &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.000001},
		BloomMetadata:     &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.000001},
	}
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes(dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketAuditKey), []byte("0123456789abcdef0123456789abcdef")))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterRetained, dal.SubGlobClusterConfig}, &commonpb.PersistedClusterState{Config: cfg, CacheEpoch: 1}))
	require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
		Revision: 1, MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes: domain.DefaultMetadataMaxKeyBytes, MetadataMaxValueBytes: domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes: domain.DefaultMetadataMaxEntityBytes, MetadataMaxCommandBytes: domain.DefaultMetadataMaxCommandBytes,
	}))
	require.NoError(t, batch.Commit())

	newMachine := func() (*state.Machine, *state.CacheSnapshotter, *bloom.FilterSet) {
		t.Helper()
		c, err := cache.New(3, meter)
		require.NoError(t, err)
		registry := state.NewStateRegistry(c, attrs)
		filters := bloom.NewFilterSet(cfg, meter)
		snapshotter := state.NewCacheSnapshotter(logger, registry, filters)
		t.Cleanup(snapshotter.Stop)
		machine, err := state.NewMachine(logger, registry, snapshotter, store, dal.NewSentinelFactory(store, false), mp,
			keystore.NewKeyStore(), state.NewSharedState(), signal.NewNotifications(), filters, "", 0,
			func(*raftpb.Entry, *dal.WriteSession) error { return nil })
		require.NoError(t, err)
		require.NoError(t, state.NewRecovery(machine, store).RecoverState())

		return machine, snapshotter, filters
	}
	machine, _, filters := newMachine()
	// Start from a complete, sealed projection as after an earlier scan/rotation.
	filters.AddCanonicalKeys(&bloom.BloomUpdates{Volumes: []attributes.U128{attributes.HashU128([]byte("older-key"))}})
	filters.SetReady(true)
	batch = store.OpenWriteSession()
	require.NoError(t, filters.PersistDirtyBlocks(batch))
	require.NoError(t, bloom.SealProjectionAt(batch, 0))
	require.NoError(t, batch.Commit())
	epoch, _ := filters.PersistedReplacement()
	filters.ConfirmPersistedReplacement(epoch)

	const ledger = "bloom-restart"
	account := domain.AccountKey{LedgerName: ledger, Account: "alice"}
	volume := domain.NewVolumeKey(ledger, account.Account, "USD", "")
	metadata := domain.MetadataKey{AccountKey: account, Key: "owner"}
	baseNeeds := func() *Coverage {
		needs := NewCoverage()
		needs.Add(dal.SubAttrLedger, []byte(ledger))
		needs.Add(dal.SubAttrBoundary, []byte(ledger))

		return needs
	}
	apply := func(index uint64, order *raftcmdpb.Order, needs *Coverage) {
		t.Helper()
		builder := NewBuilder(node.NewIndexTracker(index), machine.Registry.Cache, attrs, store, filters, logger, 0)
		build, err := builder.Build(needs, []WriteOperation{{Coverage: needs}})
		require.NoError(t, err)
		defer build.ReleaseLoaders()
		order.Technical = &raftcmdpb.OrderTechnical{Journal: &raftcmdpb.OperationJournal{AdditionalAccesses: bitsForNeeds(needs, build.ExecutionPlan.GetAttributes())}}
		proposal := &raftcmdpb.Proposal{Id: index, Date: &commonpb.Timestamp{Data: 1700000000 + index},
			CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterPolicy),
			Payload:        &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{order}}}, ExecutionPlan: build.ExecutionPlan}
		raw, err := proposal.MarshalVT()
		require.NoError(t, err)
		result, err := machine.ApplyEntries(t.Context(), store, &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: raw})
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
	}
	apply(1, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
	}}}, baseNeeds())
	credit := func(index, amount uint64, withMetadata bool) {
		needs := baseNeeds()
		for _, address := range []string{"world", account.Account} {
			key := domain.NewVolumeKey(ledger, address, "USD", "")
			needs.Add(dal.SubAttrVolume, key.Bytes())
			needs.Add(dal.SubAttrAccountIncarnation, key.AccountKey.Bytes())
		}
		transaction := &raftcmdpb.CreateTransactionOrder{Force: true, Postings: []*commonpb.Posting{{
			Source: "world", Destination: account.Account, Asset: "USD", Amount: commonpb.NewUint256FromUint64(amount),
		}}}
		if withMetadata {
			needs.Add(dal.SubAttrMetadata, metadata.Bytes())
			transaction.AccountMetadata = map[string]*commonpb.MetadataMap{account.Account: {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")}}}
		}
		apply(index, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: transaction},
			}},
		}}}, needs)
	}
	credit(2, 10, true)
	require.Equal(t, uint64(0), machine.Registry.Cache.CurrentGeneration(), "the new rows must precede the next rotation flush")

	// Restart from persisted blocks and canonical cache rows, then retire both
	// restored generations through ordinary apply rotations before the next write.
	machine, snapshotter, restarted := newMachine()
	filters = restarted
	require.NoError(t, snapshotter.RestoreFromStore(store))
	require.True(t, filters.IsReady(), "sealed blocks must use synchronous recovery")
	for _, index := range []uint64{3, 4, 5, 6, 7} {
		_, err := machine.ApplyEntries(t.Context(), store, &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryNormal)})
		require.NoError(t, err)
	}
	require.Zero(t, machine.Registry.Cache.Volumes.Size())
	credit(8, 7, false)
	stored, err := attrs.Volume.Get(store, volume.Bytes())
	require.NoError(t, err)
	require.Equal(t, uint64(17), stored.GetInput().ToBigInt().Uint64(), "a cold credit must retain the previous cumulative input")

	needs := NewCoverage()
	needs.Add(dal.SubAttrAccountIncarnation, account.Bytes())
	needs.Add(dal.SubAttrMetadata, metadata.Bytes())
	build, err := NewBuilder(node.NewIndexTracker(9), machine.Registry.Cache, attrs, store, filters, logger, 0).Build(needs, nil)
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	seed := metadataPlan(t, build.ExecutionPlan)
	require.NotNil(t, seed.GetValue(), "cold metadata must also retain canonical Bloom membership")
	value := &commonpb.MetadataValue{}
	require.NoError(t, value.UnmarshalVT(seed.GetValue().GetRawValue()))
	require.Equal(t, commonpb.NewStringValue("alice"), value)
}

func metadataPlan(t *testing.T, execution *raftcmdpb.ExecutionPlan) *raftcmdpb.AttributeCoverage {
	t.Helper()
	for _, plan := range execution.GetAttributes() {
		if plan.GetAttrCode() == uint32(dal.SubAttrMetadata) {
			return plan
		}
	}
	t.Fatal("metadata coverage missing")

	return nil
}
