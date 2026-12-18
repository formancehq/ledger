package usagebuilder

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

const usageFSMAuditKey = "0123456789abcdef0123456789abcdef"

type usageFSMNotifier struct{}

func (usageFSMNotifier) NotifyLogsCommitted(uint64) {}
func (usageFSMNotifier) NotifyConfigChanged()       {}

// newUsageFSMMachine commits real FSM logs for usage projection tests.
func newUsageFSMMachine(t *testing.T) (*state.Machine, *dal.Store, *attributes.Attributes) {
	t.Helper()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meterProvider := noop.NewMeterProvider()

	store, err := dal.NewStore(t.TempDir(), logger, meterProvider.Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAuditKey}, []byte(usageFSMAuditKey)))
	require.NoError(t, batch.Commit())

	attrs := attributes.New()

	c, err := cache.New(1000, meterProvider.Meter("test"))
	require.NoError(t, err)

	registry := state.NewStateRegistry(c, attrs)

	machine, err := state.NewMachine(
		logger,
		registry,
		state.NewCacheSnapshotter(logger, registry, nil),
		store,
		dal.NewSentinelFactory(store, false),
		meterProvider,
		keystore.NewKeyStore(),
		state.NewSharedState(),
		usageFSMNotifier{},
		nil,
		usageFSMAuditKey,
		0,
		func(*raftpb.Entry, *dal.WriteSession) error { return nil },
	)
	require.NoError(t, err)

	machine.State.UpdateClusterPolicy(&commonpb.ClusterPolicy{
		Revision: 1, QueryCheckpointLimit: 10,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
	})

	return machine, store, attrs
}

func TestUsageFSMCellRecreationWithinIncarnation(t *testing.T) {
	t.Parallel()
	for _, color := range []string{"", "RED"} {
		for _, cycles := range []int{1, 2} {
			for _, grouped := range []bool{false, true} {
				t.Run(fmt.Sprintf("color=%s/cycles=%d/grouped=%t", color, cycles, grouped), func(t *testing.T) {
					t.Parallel()
					machine, primary, attrs := newUsageFSMMachine(t)
					usage, err := usagestore.New(t.TempDir(), logging.NopZap(), usagestore.DefaultConfig())
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, usage.Close()) })
					var index uint64
					apply := func(orders ...*raftcmdpb.Order) {
						t.Helper()
						index++
						var plans []*raftcmdpb.AttributeCoverage
						seen := map[string]bool{}
						add := func(code byte, key []byte) {
							id, tag := attributes.MakeKey(key)
							identity := fmt.Sprintf("%d:%x", code, key)
							if seen[identity] {
								return
							}
							seen[identity] = true
							plans = append(plans, &raftcmdpb.AttributeCoverage{Id: &raftcmdpb.AttributeID{Id: id[:], Tag: tag}, AttrCode: uint32(code)})
						}
						for _, o := range orders {
							add(dal.SubAttrLedger, domain.LedgerKey{Name: "ledger"}.Bytes())
							add(dal.SubAttrBoundary, domain.LedgerKey{Name: "ledger"}.Bytes())
							for _, p := range o.GetLedgerScoped().GetApply().GetCreateTransaction().GetPostings() {
								for _, a := range []string{p.GetSource(), p.GetDestination()} {
									add(dal.SubAttrAccountIncarnation, domain.AccountKey{LedgerName: "ledger", Account: a}.Bytes())
									add(dal.SubAttrVolume, domain.NewVolumeKey("ledger", a, p.GetAsset(), p.GetColor()).Bytes())
								}
							}
						}
						bits := make([]byte, (len(plans)+7)/8)
						for i := range plans {
							bits[i/8] |= 1 << (i % 8)
						}
						for _, o := range orders {
							o.Technical = &raftcmdpb.OrderTechnical{CoverageBits: bits}
						}
						proposal := &raftcmdpb.Proposal{Id: index, Date: &commonpb.Timestamp{Data: 1700000000 + index}, Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: orders}}, ExecutionPlan: &raftcmdpb.ExecutionPlan{Attributes: plans}, CallerSnapshot: &commonpb.CallerSnapshot{Principal: &commonpb.CallerSnapshot_AuthDisabled{AuthDisabled: &commonpb.AuthDisabledCaller{}}}}
						data, err := proto.Marshal(proposal)
						require.NoError(t, err)
						result, err := machine.ApplyEntries(t.Context(), primary, &raftpb.Entry{Index: new(index), Term: proto.Uint64(1), Type: new(raftpb.EntryNormal), Data: data})
						require.NoError(t, err)
						for _, r := range result.Results {
							require.NoError(t, r.Error)
						}
					}
					move := func(source, destination, asset string) *raftcmdpb.Order {
						return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{Postings: []*commonpb.Posting{{Source: source, Destination: destination, Asset: asset, Color: color, Amount: commonpb.NewUint256FromUint64(5)}}}}}}}}}
					}
					apply(&raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{AccountTypes: map[string]*commonpb.AccountType{"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}}}}}})
					apply(move("world", "ephemeral:one", "EUR"))
					account := domain.AccountKey{LedgerName: "ledger", Account: "ephemeral:one"}
					prior, err := attrs.AccountIncarnation.Get(primary, account.Bytes())
					require.NoError(t, err)
					require.NotNil(t, prior)
					orders := []*raftcmdpb.Order{move("world", account.Account, "USD")}
					for range cycles {
						orders = append(orders, move(account.Account, "world", "USD"), move("world", account.Account, "USD"))
					}
					if grouped {
						apply(orders...)
					} else {
						for _, o := range orders {
							apply(o)
						}
					}
					current, err := attrs.AccountIncarnation.Get(primary, account.Bytes())
					require.NoError(t, err)
					require.NotNil(t, current)
					require.Equal(t, prior.GetBirthSequence(), current.GetBirthSequence(), "EUR keeps the original account incarnation open")
					require.Equal(t, uint64(2), current.GetVolumeCount())
					for _, asset := range []string{"EUR", "USD"} {
						volume, err := attrs.Volume.Get(primary, domain.NewVolumeKey("ledger", account.Account, asset, color).Bytes())
						require.NoError(t, err)
						require.NotNil(t, volume)
						// Purging a cell resets its gross counters even while EUR
						// keeps the account incarnation alive.
						require.Equal(t, commonpb.NewUint256FromUint64(5), volume.GetInput())
						require.Equal(t, commonpb.NewUint256FromUint64(0), volume.GetOutput())
					}
					builder := newTestBuilder(primary, usage, 200)
					_, err = builder.processAuditEntries(t.Context(), 0, time.Time{})
					require.NoError(t, err)
					count, err := usage.GetCounter("ledger", usagestore.CounterVolume)
					require.NoError(t, err)
					assert.Equal(t, uint64(4), count)
					count, err = usage.GetAccountVolumeCount("ledger", account.Account)
					require.NoError(t, err)
					assert.Equal(t, uint64(2), count)
					count, err = usage.GetCounter("ledger", usagestore.CounterEphemeralEvicted)
					require.NoError(t, err)
					assert.Equal(t, uint64(cycles), count)
				})
			}
		}
	}
}
