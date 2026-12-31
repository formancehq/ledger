package plan

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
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

const (
	bloomRestartLedger    = "bloom-restart"
	bloomRestartThreshold = 3
)

// bloomRestartHarness drives one node through the production plan builder, FSM
// apply path and recovery, over a store that outlives each restarted machine.
type bloomRestartHarness struct {
	store       *dal.Store
	attrs       *attributes.Attributes
	account     domain.AccountKey
	volume      domain.VolumeKey
	metadata    domain.MetadataKey
	machine     *state.Machine
	snapshotter *state.CacheSnapshotter
	filters     *bloom.FilterSet
}

func bloomRestartConfig(threshold uint64) *commonpb.ClusterConfig {
	return &commonpb.ClusterConfig{
		RotationThreshold: threshold,
		BloomVolumes:      &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.000001},
		BloomMetadata:     &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.000001},
	}
}

func bloomRestartPolicy(revision uint64) *commonpb.ClusterPolicy {
	return &commonpb.ClusterPolicy{
		Revision: revision, QueryCheckpointLimit: 1, MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes: domain.DefaultMetadataMaxKeyBytes, MetadataMaxValueBytes: domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes: domain.DefaultMetadataMaxEntityBytes, MetadataMaxCommandBytes: domain.DefaultMetadataMaxCommandBytes,
	}
}

// newBloomRestartHarness starts from a complete, sealed projection, as after an
// earlier scan and rotation, and creates the ledger at index 1.
func newBloomRestartHarness(t *testing.T) *bloomRestartHarness {
	t.Helper()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	account := domain.AccountKey{LedgerName: bloomRestartLedger, Account: "alice"}
	h := &bloomRestartHarness{
		store: store, attrs: attributes.New(), account: account,
		volume:   domain.NewVolumeKey(bloomRestartLedger, account.Account, "USD", ""),
		metadata: domain.MetadataKey{AccountKey: account, Key: "owner"},
	}
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes(dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketAuditKey), []byte("0123456789abcdef0123456789abcdef")))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterRetained, dal.SubGlobClusterConfig},
		&commonpb.PersistedClusterState{Config: bloomRestartConfig(bloomRestartThreshold), CacheEpoch: 1}))
	require.NoError(t, state.SaveClusterPolicy(batch, bloomRestartPolicy(1)))
	require.NoError(t, batch.Commit())

	h.boot(t)
	h.filters.AddCanonicalKeys(&bloom.BloomUpdates{Volumes: []attributes.U128{attributes.HashU128([]byte("older-key"))}})
	h.filters.SetReady(true)
	batch = store.OpenWriteSession()
	require.NoError(t, h.filters.PersistDirtyBlocks(batch))
	require.NoError(t, bloom.SealProjectionAt(batch, 0))
	require.NoError(t, batch.Commit())
	epoch, _ := h.filters.PersistedReplacement()
	h.filters.ConfirmPersistedReplacement(epoch)

	require.NoError(t, h.apply(t, 1, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: bloomRestartLedger, Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
	}}}, h.ledgerNeeds(), nil))

	return h
}

func (h *bloomRestartHarness) boot(t *testing.T) {
	t.Helper()
	logger := logging.Testing()
	mp := noop.NewMeterProvider()
	meter := mp.Meter("test")
	c, err := cache.New(bloomRestartThreshold, meter)
	require.NoError(t, err)
	registry := state.NewStateRegistry(c, h.attrs)
	h.filters = bloom.NewFilterSet(bloomRestartConfig(bloomRestartThreshold), meter)
	h.snapshotter = state.NewCacheSnapshotter(logger, registry, h.filters)
	t.Cleanup(h.snapshotter.Stop)
	h.machine, err = state.NewMachine(logger, registry, h.snapshotter, h.store, dal.NewSentinelFactory(h.store, false), mp,
		keystore.NewKeyStore(), state.NewSharedState(), signal.NewNotifications(), h.filters, "", 0,
		func(*raftpb.Entry, *commonpb.CapabilityState) error { return nil })
	require.NoError(t, err)
	require.NoError(t, state.NewRecovery(h.machine, h.store).RecoverState())
}

func (h *bloomRestartHarness) restart(t *testing.T) {
	t.Helper()
	h.boot(t)
	require.NoError(t, h.snapshotter.RestoreFromStore(h.store))
	require.True(t, h.filters.IsReady(), "sealed blocks must use synchronous recovery")
}

func (h *bloomRestartHarness) builder(index uint64) *Builder {
	return NewBuilder(node.NewIndexTracker(index), h.machine.Registry.Cache, h.attrs, h.store, h.filters, logging.Testing(), 0)
}

func (h *bloomRestartHarness) ledgerNeeds() *Coverage {
	needs := NewCoverage()
	needs.Add(dal.SubAttrLedger, []byte(bloomRestartLedger))
	needs.Add(dal.SubAttrBoundary, []byte(bloomRestartLedger))

	return needs
}

func (h *bloomRestartHarness) postingNeeds(accounts ...string) *Coverage {
	needs := h.ledgerNeeds()
	for _, address := range accounts {
		key := domain.NewVolumeKey(bloomRestartLedger, address, "USD", "")
		needs.Add(dal.SubAttrVolume, key.Bytes())
		needs.Add(dal.SubAttrAccountIncarnation, key.AccountKey.Bytes())
	}

	return needs
}

func (h *bloomRestartHarness) applyProposal(t *testing.T, index uint64, proposal *raftcmdpb.Proposal) error {
	t.Helper()
	proposal.Id = index
	proposal.Date = &commonpb.Timestamp{Data: 1700000000 + index}
	proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterPolicy)
	raw, err := proposal.MarshalVT()
	require.NoError(t, err)
	result, err := h.machine.ApplyEntries(t.Context(), h.store, &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: raw})
	require.NoError(t, err)

	return result.Results[0].Error
}

func (h *bloomRestartHarness) apply(t *testing.T, index uint64, order *raftcmdpb.Order, needs *Coverage, journal *raftcmdpb.PreparationReadJournal) error {
	t.Helper()
	build, err := h.builder(index).Build(needs, []WriteOperation{{Coverage: needs}})
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	order.Technical = &raftcmdpb.OrderTechnical{CoverageBits: bitsForNeeds(needs, build.ExecutionPlan.GetAttributes()), PreparationReadJournal: journal}

	return h.applyProposal(t, index, &raftcmdpb.Proposal{
		Payload:       &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{order}}},
		ExecutionPlan: build.ExecutionPlan,
	})
}

func (h *bloomRestartHarness) applyTransaction(t *testing.T, index uint64, transaction *raftcmdpb.CreateTransactionOrder, needs *Coverage, journal *raftcmdpb.PreparationReadJournal) error {
	t.Helper()

	return h.apply(t, index, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: bloomRestartLedger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: transaction},
		}},
	}}}, needs, journal)
}

func (h *bloomRestartHarness) credit(t *testing.T, index, amount uint64, withMetadata bool) {
	t.Helper()
	needs := h.postingNeeds("world", h.account.Account)
	transaction := &raftcmdpb.CreateTransactionOrder{Force: true, Postings: []*commonpb.Posting{{
		Source: "world", Destination: h.account.Account, Asset: "USD", Amount: commonpb.NewUint256FromUint64(amount),
	}}}
	if withMetadata {
		needs.Add(dal.SubAttrMetadata, h.metadata.Bytes())
		transaction.AccountMetadata = map[string]*commonpb.MetadataMap{h.account.Account: {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("alice")}}}
	}
	require.NoError(t, h.applyTransaction(t, index, transaction, needs, nil))
}

func (h *bloomRestartHarness) applyEmpty(t *testing.T, indexes ...uint64) {
	t.Helper()
	for _, index := range indexes {
		_, err := h.machine.ApplyEntries(t.Context(), h.store, &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryNormal)})
		require.NoError(t, err)
	}
}

func (h *bloomRestartHarness) changeThreshold(t *testing.T, index, threshold uint64) {
	t.Helper()
	policy := bloomRestartPolicy(2)
	policy.SetTechnicalConfig(bloomRestartConfig(threshold))
	require.NoError(t, h.applyProposal(t, index, &raftcmdpb.Proposal{
		Payload: &raftcmdpb.Proposal_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: policy}},
	}))
	require.Equal(t, threshold, h.machine.Registry.Cache.GenerationThreshold())
}

func (h *bloomRestartHarness) storedInput(t *testing.T) uint64 {
	t.Helper()
	stored, err := h.attrs.Volume.Get(h.store, h.volume.Bytes())
	require.NoError(t, err)

	return stored.GetInput().ToBigInt().Uint64()
}

// storedMetadataSource reads account metadata from the store, as admission does.
type storedMetadataSource struct{ h *bloomRestartHarness }

func (storedMetadataSource) Balance(_, _, _ string) (*big.Int, error) { return new(big.Int), nil }

func (s storedMetadataSource) Metadata(account, key string) (string, bool, error) {
	metadata := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: bloomRestartLedger, Account: account}, Key: key}
	value, err := s.h.attrs.Metadata.Get(s.h.store, metadata.Bytes())
	if err != nil || value == nil {
		return "", false, err
	}

	return commonpb.MetadataValueToString(value), true, nil
}

func TestBloomRestartAfterAccountWritePreservesColdCreditAndMetadata(t *testing.T) {
	t.Parallel()
	h := newBloomRestartHarness(t)
	h.credit(t, 2, 10, true)
	require.Equal(t, uint64(0), h.machine.Registry.Cache.CurrentGeneration(), "the new rows must precede the next rotation flush")

	// Restart from persisted blocks and canonical cache rows, then retire both
	// restored generations through ordinary apply rotations before the next write.
	h.restart(t)
	h.applyEmpty(t, 3, 4, 5, 6, 7)
	require.Zero(t, h.machine.Registry.Cache.Volumes.Size())
	h.credit(t, 8, 7, false)
	require.Equal(t, uint64(17), h.storedInput(t), "a cold credit must retain the previous cumulative input")

	needs := NewCoverage()
	needs.Add(dal.SubAttrAccountIncarnation, h.account.Bytes())
	needs.Add(dal.SubAttrMetadata, h.metadata.Bytes())
	build, err := h.builder(9).Build(needs, nil)
	require.NoError(t, err)
	defer build.ReleaseLoaders()
	seed := metadataPlan(t, build.ExecutionPlan)
	require.NotNil(t, seed.GetValue(), "cold metadata must also retain canonical Bloom membership")
	value := &commonpb.MetadataValue{}
	require.NoError(t, value.UnmarshalVT(seed.GetValue().GetRawValue()))
	require.Equal(t, commonpb.NewStringValue("alice"), value)
}

// A rotation-threshold change drops both cache generations, so a restart before
// the next rotation can only learn the preceding writes from the Bloom blocks.
func TestBloomRestartAfterThresholdChangeKeepsEarlierWrites(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		restart bool
	}{
		{name: "live node"},
		{name: "restarted node", restart: true},
	} {
		// The account is written by the rotating entry itself, after that
		// rotation flushed the dirty blocks.
		setup := func(t *testing.T) *bloomRestartHarness {
			t.Helper()
			h := newBloomRestartHarness(t)
			h.applyEmpty(t, 2, 3)
			h.credit(t, 4, 10, true)
			require.Equal(t, uint64(1), h.machine.Registry.Cache.CurrentGeneration())
			h.changeThreshold(t, 5, 2)
			require.Zero(t, h.machine.Registry.Cache.Volumes.Size())
			if tc.restart {
				h.restart(t)
			}

			return h
		}
		t.Run(tc.name+"/credit", func(t *testing.T) {
			t.Parallel()
			h := setup(t)
			require.Equal(t, uint64(10), h.storedInput(t))
			h.credit(t, 6, 7, false)
			require.Equal(t, uint64(17), h.storedInput(t), "a cold credit must retain the previous cumulative input")
		})
		t.Run(tc.name+"/metadata", func(t *testing.T) {
			t.Parallel()
			h := setup(t)
			stored, err := h.attrs.Metadata.Get(h.store, h.metadata.Bytes())
			require.NoError(t, err)
			require.Equal(t, commonpb.NewStringValue("alice"), stored)
			const script = `
vars { string $owner = meta(@alice, "owner") }
send [USD 1] (source = @world destination = @merchant)
set_tx_meta("owner", $owner)
`
			// Admission reads the metadata from the store; apply reads it from the plan.
			journal := &domain.PreparationReadJournal{}
			_, err = numscript.PrepareNumscriptDependencies(numscript.NewNumscriptCache(1), script, nil,
				bloomRestartLedger, storedMetadataSource{h}, false, journal)
			require.NoError(t, err)
			require.Len(t, journal.Reads(), 1)
			needs := h.postingNeeds("world", "merchant")
			needs.Add(dal.SubAttrMetadata, h.metadata.Bytes())
			needs.Add(dal.SubAttrAccountIncarnation, h.account.Bytes())
			require.NoError(t, h.applyTransaction(t, 6, &raftcmdpb.CreateTransactionOrder{Script: &commonpb.Script{Plain: script}},
				needs, &raftcmdpb.PreparationReadJournal{
					Reads: journal.Reads(), Outcome: raftcmdpb.PreparationReadJournal_EXECUTION_READY,
				}), "a script must read the acknowledged account metadata")
		})
	}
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
