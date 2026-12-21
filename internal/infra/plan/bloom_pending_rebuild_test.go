package plan

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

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

func TestBloomRebuildPreservesPendingAccountWrites(t *testing.T) {
	t.Parallel()
	for _, pipelined := range []bool{false, true} {
		for _, precommit := range []bool{true, false} {
			for _, reopen := range []bool{false, true} {
				t.Run(fmt.Sprintf("pipelined=%t/precommit=%t/reopen=%t", pipelined, precommit, reopen), func(t *testing.T) {
					t.Parallel()
					logger := logging.Testing()
					mp := noop.NewMeterProvider()
					meter := mp.Meter("test")
					storePath := t.TempDir()
					store, err := dal.NewStore(storePath, logger, meter, dal.DefaultConfig())
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, store.Close()) })
					attrs := attributes.New()
					cfg := &commonpb.ClusterConfig{
						RotationThreshold: 5,
						BloomVolumes:      &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.000001},
						BloomMetadata:     &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.000001},
					}
					batch := store.OpenWriteSession()
					require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAuditKey}, []byte("0123456789abcdef0123456789abcdef")))
					require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterConfig}, &commonpb.PersistedClusterState{Config: cfg, CacheEpoch: 1}))
					require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{
						Revision: 1, MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
						MetadataMaxKeyBytes: domain.DefaultMetadataMaxKeyBytes, MetadataMaxValueBytes: domain.DefaultMetadataMaxValueBytes,
						MetadataMaxEntityBytes: domain.DefaultMetadataMaxEntityBytes, MetadataMaxCommandBytes: domain.DefaultMetadataMaxCommandBytes,
					}))
					require.NoError(t, batch.Commit())

					newMachine := func() (*state.Machine, *state.CacheSnapshotter, *bloom.FilterSet) {
						t.Helper()
						c, err := cache.New(5, meter)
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
					machine, populate, filters := newMachine()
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
					entry := func(index uint64, order *raftcmdpb.Order, needs *Coverage) *raftpb.Entry {
						t.Helper()
						builder := NewBuilder(node.NewIndexTracker(index), machine.Registry.Cache, attrs, store, filters, logger, 0)
						build, err := builder.Build(needs, []WriteOperation{{Coverage: needs}})
						require.NoError(t, err)
						defer build.ReleaseLoaders()
						if index == 12 {
							var found bool
							volumeID := attributes.HashU128(volume.Bytes())
							for _, seed := range build.ExecutionPlan.GetAttributes() {
								if seed.GetAttrCode() == uint32(dal.SubAttrVolume) && string(seed.GetId().GetId()) == string(volumeID[:]) {
									require.NotNil(t, seed.GetValue(), "cold credit must preload the previous cumulative volume")
									previous := &raftcmdpb.VolumePair{}
									require.NoError(t, previous.UnmarshalVT(seed.GetValue().GetRawValue()))
									require.Equal(t, uint64(10), previous.GetInput().ToBigInt().Uint64())
									found = true
								}
							}
							require.True(t, found, "target volume coverage missing")
						}
						order.Technical = &raftcmdpb.OrderTechnical{CoverageBits: bitsForNeeds(needs, build.ExecutionPlan.GetAttributes())}
						proposal := &raftcmdpb.Proposal{Id: index, Date: &commonpb.Timestamp{Data: 1700000000 + index},
							CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterPolicy),
							Payload:        &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{order}}}, ExecutionPlan: build.ExecutionPlan}
						raw, err := proposal.MarshalVT()
						require.NoError(t, err)

						return &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: raw}
					}
					apply := func(e *raftpb.Entry) {
						t.Helper()
						result, err := machine.ApplyEntries(t.Context(), store, e)
						require.NoError(t, err)
						require.NoError(t, result.Results[0].Error)
					}

					apply(entry(1, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
						Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
					}}}, baseNeeds()))
					credit := func(index, amount uint64, withMetadata bool) *raftpb.Entry {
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

						return entry(index, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
							Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
								Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: transaction},
							}},
						}}}, needs)
					}
					first := credit(2, 10, true)
					nextCfg := proto.Clone(cfg).(*commonpb.ClusterConfig)
					nextCfg.BloomVolumes.ExpectedKeys = 2000
					nextCfg.BloomMetadata.ExpectedKeys = 2000
					emptyReplacement := bloom.NewFilterSet(nextCfg, meter)
					require.False(t, emptyReplacement.FilterForAttrType(dal.SubAttrVolume).MayContain(attributes.HashU128(volume.Bytes())), "fixture must not hide missing membership with collisions")
					require.False(t, emptyReplacement.FilterForAttrType(dal.SubAttrMetadata).MayContain(attributes.HashU128(metadata.Bytes())))
					policy := &commonpb.ClusterPolicy{
						Revision: 2, QueryCheckpointLimit: 10, MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
						MetadataMaxKeyBytes: domain.DefaultMetadataMaxKeyBytes, MetadataMaxValueBytes: domain.DefaultMetadataMaxValueBytes,
						MetadataMaxEntityBytes: domain.DefaultMetadataMaxEntityBytes, MetadataMaxCommandBytes: domain.DefaultMetadataMaxCommandBytes,
					}
					policy.SetTechnicalConfig(nextCfg)
					proposal := &raftcmdpb.Proposal{Id: 3, Date: &commonpb.Timestamp{Data: 1700000003},
						CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterPolicy),
						Payload:        &raftcmdpb.Proposal_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: policy}}}
					raw, err := proposal.MarshalVT()
					require.NoError(t, err)
					configEntry := &raftpb.Entry{Index: new(uint64(3)), Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: raw}
					var prepared []*state.PreparedBatch
					if pipelined {
						pb, err := machine.PrepareEntries(t.Context(), store, first)
						require.NoError(t, err)
						t.Cleanup(pb.Close)
						prepared = append(prepared, pb)
						pb, err = machine.PrepareEntries(t.Context(), store, configEntry)
						require.NoError(t, err)
						t.Cleanup(pb.Close)
						prepared = append(prepared, pb)
					} else {
						pb, err := machine.PrepareEntries(t.Context(), store, first, configEntry)
						require.NoError(t, err)
						t.Cleanup(pb.Close)
						require.Len(t, pb.Result.Results, 2, "credit and policy must share one PreparedBatch")
						prepared = append(prepared, pb)
					}
					for _, pb := range prepared {
						for _, result := range pb.Result.Results {
							require.NoError(t, result.Error)
						}
					}
					require.False(t, filters.IsReady())
					select {
					case <-machine.BloomRebuildCh():
					default:
						t.Fatal("policy must signal a rebuild")
					}
					commit := func() {
						for _, pb := range prepared {
							require.NoError(t, machine.CommitPreparedBatch(t.Context(), pb))
						}
					}
					if !precommit {
						commit()
					}
					// Readiness is the completion barrier: the scan must finish before commit.
					populate.StartAsyncBloomPopulate(store, "pending-account regression")
					require.Eventually(t, filters.IsReady, 5*time.Second, time.Millisecond)
					require.True(t, filters.FilterForAttrType(dal.SubAttrVolume).MayContain(attributes.HashU128(volume.Bytes())))
					require.True(t, filters.FilterForAttrType(dal.SubAttrMetadata).MayContain(attributes.HashU128(metadata.Bytes())))
					if precommit {
						commit()
					}
					storedFirst, err := attrs.Volume.Get(store, volume.Bytes())
					require.NoError(t, err)
					require.Equal(t, uint64(10), storedFirst.GetInput().ToBigInt().Uint64())
					incarnationBefore, err := attrs.AccountIncarnation.Get(store, account.Bytes())
					require.NoError(t, err)
					require.Equal(t, uint64(1), incarnationBefore.GetVolumeCount())
					require.Equal(t, uint64(1), incarnationBefore.GetLiveVolumeCount())
					for index := uint64(4); index <= 11; index++ {
						_, err := machine.ApplyEntries(t.Context(), store, &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryNormal)})
						require.NoError(t, err)
					}
					require.Zero(t, machine.Registry.Cache.Volumes.Size())
					verified, err := bloom.HasVerifiedProjection(store)
					require.NoError(t, err)
					require.True(t, verified, "rotation must seal the replacement projection")
					if reopen {
						populate.Stop()
						require.NoError(t, store.Close())
						store, err = dal.NewStore(storePath, logger, meter, dal.DefaultConfig())
						require.NoError(t, err)
						machine, populate, filters = newMachine()
						require.NoError(t, populate.RestoreFromStore(store))
						require.True(t, filters.IsReady(), "sealed replacement must restore synchronously")
					}
					apply(credit(12, 5, false))

					stored, err := attrs.Volume.Get(store, volume.Bytes())
					require.NoError(t, err)
					require.Equal(t, uint64(15), stored.GetInput().ToBigInt().Uint64(), "a cold credit must retain the previous cumulative input")

					incarnationAfter, err := attrs.AccountIncarnation.Get(store, account.Bytes())
					require.NoError(t, err)
					require.Equal(t, incarnationBefore.GetBirthSequence(), incarnationAfter.GetBirthSequence())
					require.Equal(t, incarnationBefore.GetVolumeCount(), incarnationAfter.GetVolumeCount())
					require.Equal(t, incarnationBefore.GetLiveVolumeCount(), incarnationAfter.GetLiveVolumeCount())
					needs := NewCoverage()
					needs.Add(dal.SubAttrAccountIncarnation, account.Bytes())
					needs.Add(dal.SubAttrMetadata, metadata.Bytes())
					build, err := NewBuilder(node.NewIndexTracker(13), machine.Registry.Cache, attrs, store, filters, logger, 0).Build(needs, nil)
					require.NoError(t, err)
					defer build.ReleaseLoaders()
					seed := metadataPlan(t, build.ExecutionPlan)
					require.NotNil(t, seed.GetValue(), "cold metadata must also retain canonical Bloom membership")
					value := &commonpb.MetadataValue{}
					require.NoError(t, value.UnmarshalVT(seed.GetValue().GetRawValue()))
					require.Equal(t, commonpb.NewStringValue("alice"), value)
				})
			}
		}
	}
}
