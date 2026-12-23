package check

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const fsmAuditKey = "0123456789abcdef0123456789abcdef"

type fsmNotifier struct{}

func (fsmNotifier) NotifyLogsCommitted(uint64) {}
func (fsmNotifier) NotifyConfigChanged()       {}

func newFSMMachine(t *testing.T) (*state.Machine, *dal.Store, *attributes.Attributes) {
	t.Helper()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meterProvider := noop.NewMeterProvider()

	store, err := dal.NewStore(t.TempDir(), logger, meterProvider.Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes(dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketAuditKey), []byte(fsmAuditKey)))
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
		fsmNotifier{},
		nil,
		fsmAuditKey,
		0,
		func(*raftpb.Entry, *commonpb.CapabilityState) error { return nil },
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

type fsmCoverageItem struct {
	code byte
	key  []byte
}

// applyFSMProposal drives one proposal through the real apply path,
// resolving the execution plan the gated attribute reads need.
func applyFSMProposal(t *testing.T, machine *state.Machine, store *dal.Store, attrs *attributes.Attributes, index uint64, orders ...*raftcmdpb.Order) {
	t.Helper()
	result := applyFSMProposalResult(t, machine, store, attrs, index, orders...)
	for _, r := range result.Results {
		require.NoError(t, r.Error)
	}
}

func applyFSMProposalResult(
	t *testing.T,
	machine *state.Machine,
	store *dal.Store,
	attrs *attributes.Attributes,
	index uint64,
	orders ...*raftcmdpb.Order,
) *state.ApplyEntriesResult {
	t.Helper()

	return applyFSMProposalWith(t, machine, store, attrs, index, nil, orders...)
}

// applyFSMProposalWith lets mutate adjust the proposal before it is applied.
func applyFSMProposalWith(
	t *testing.T,
	machine *state.Machine,
	store *dal.Store,
	attrs *attributes.Attributes,
	index uint64,
	mutate func(*raftcmdpb.Proposal),
	orders ...*raftcmdpb.Order,
) *state.ApplyEntriesResult {
	t.Helper()

	var (
		canonicals []fsmCoverageItem
		seen       = map[string]struct{}{}
	)
	add := func(code byte, key []byte) {
		dedupe := string(append([]byte{code}, key...))
		if _, ok := seen[dedupe]; ok {
			return
		}
		seen[dedupe] = struct{}{}
		canonicals = append(canonicals, fsmCoverageItem{code: code, key: key})
	}

	for _, order := range orders {
		ledger := order.GetLedgerScoped().GetLedger()
		add(dal.SubAttrLedger, domain.LedgerKey{Name: ledger}.Bytes())
		add(dal.SubAttrBoundary, domain.LedgerKey{Name: ledger}.Bytes())

		if meta := order.GetLedgerScoped().GetApply().GetAddMetadata(); meta != nil {
			account := meta.GetTarget().GetAccount().GetAddr()

			for key := range meta.GetMetadata() {
				add(dal.SubAttrMetadata, domain.MetadataKey{
					AccountKey: domain.AccountKey{LedgerName: ledger, Account: account},
					Key:        key,
				}.Bytes())
				add(dal.SubAttrAccountIncarnation, domain.AccountKey{LedgerName: ledger, Account: account}.Bytes())
			}
		}

		if meta := order.GetLedgerScoped().GetApply().GetDeleteMetadata(); meta != nil {
			if target := meta.GetTarget().GetAccount(); target != nil {
				account := domain.AccountKey{LedgerName: ledger, Account: target.GetAddr()}
				add(dal.SubAttrMetadata, (domain.MetadataKey{AccountKey: account, Key: meta.GetKey()}).Bytes())
				add(dal.SubAttrAccountIncarnation, account.Bytes())
			}
		}

		if createIndex := order.GetLedgerScoped().GetApply().GetCreateIndex(); createIndex != nil {
			add(dal.SubAttrIndex, domain.IndexKey{LedgerName: ledger, Canonical: indexes.Canonical(createIndex.GetId())}.Bytes())
		}

		if createIndex := order.GetSystemScoped().GetCreateBucketIndex(); createIndex != nil {
			add(dal.SubAttrIndex, indexes.KeyFor("", createIndex.GetId()).Bytes())
		}
		if dropIndex := order.GetSystemScoped().GetDropBucketIndex(); dropIndex != nil {
			add(dal.SubAttrIndex, indexes.KeyFor("", dropIndex.GetId()).Bytes())
		}

		create := order.GetLedgerScoped().GetApply().GetCreateTransaction()
		if create == nil {
			continue
		}

		if create.GetReference() != "" {
			add(dal.SubAttrReference, domain.TransactionReferenceKey{LedgerName: ledger, Reference: create.GetReference()}.Bytes())
		}

		for _, posting := range create.GetPostings() {
			for _, account := range []string{posting.GetSource(), posting.GetDestination()} {
				add(dal.SubAttrVolume, domain.NewVolumeKey(ledger, account, posting.GetAsset(), "").Bytes())
				add(dal.SubAttrAccountIncarnation, domain.AccountKey{LedgerName: ledger, Account: account}.Bytes())
			}
		}
	}
	for _, item := range slices.Clone(canonicals) {
		var account domain.AccountKey
		switch item.code {
		case dal.SubAttrVolume:
			var key domain.VolumeKey
			require.NoError(t, key.Unmarshal(item.key))
			account = key.AccountKey
		case dal.SubAttrMetadata:
			var key domain.MetadataKey
			require.NoError(t, key.Unmarshal(item.key))
			account = key.AccountKey
		default:
			continue
		}
		add(dal.SubAttrAccountIncarnation, account.Bytes())
	}

	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)

	plans := make([]*raftcmdpb.AttributeCoverage, 0, len(canonicals))

	for _, item := range canonicals {
		id, tag := attributes.MakeKey(item.key)
		plan := &raftcmdpb.AttributeCoverage{
			Id:       &raftcmdpb.AttributeID{Id: id[:], Tag: tag},
			AttrCode: uint32(item.code),
		}
		var raw []byte

		switch item.code {
		case dal.SubAttrLedger:
			value, getErr := attrs.Ledger.Get(handle, item.key)
			require.NoError(t, getErr)
			if value != nil {
				raw, err = value.MarshalVT()
			}
		case dal.SubAttrBoundary:
			value, getErr := attrs.Boundary.Get(handle, item.key)
			require.NoError(t, getErr)
			if value != nil {
				raw, err = value.MarshalVT()
			}
		case dal.SubAttrVolume:
			value, getErr := attrs.Volume.Get(handle, item.key)
			require.NoError(t, getErr)
			if value != nil {
				raw, err = value.MarshalVT()
			}
		case dal.SubAttrAccountIncarnation:
			value, getErr := attrs.AccountIncarnation.Get(handle, item.key)
			require.NoError(t, getErr)
			if value != nil {
				raw, err = value.MarshalVT()
			}
		case dal.SubAttrMetadata:
			value, getErr := attrs.Metadata.Get(handle, item.key)
			require.NoError(t, getErr)
			if value != nil {
				raw, err = value.MarshalVT()
			}
		case dal.SubAttrReference:
			value, getErr := attrs.References.Get(handle, item.key)
			require.NoError(t, getErr)
			if value != nil {
				raw, err = value.MarshalVT()
			}
		case dal.SubAttrIndex:
			value, getErr := attrs.Index.Get(handle, item.key)
			require.NoError(t, getErr)
			if value != nil {
				raw, err = value.MarshalVT()
			}
		}

		require.NoError(t, err)

		if raw != nil {
			plan.Value = &raftcmdpb.AttributeValue{RawValue: raw}
		}

		plans = append(plans, plan)
	}

	require.NoError(t, handle.Close())

	bits := make([]byte, (len(plans)+7)/8)
	for i := range plans {
		bits[i/8] |= 1 << (i % 8)
	}

	for _, order := range orders {
		if order.GetTechnical() == nil {
			order.Technical = &raftcmdpb.OrderTechnical{}
		}
		order.Technical.CoverageBits = bits
	}

	proposal := &raftcmdpb.Proposal{
		Id:      index,
		Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: orders}},
		Date:    &commonpb.Timestamp{Data: 1700000000 + index},
		CallerSnapshot: &commonpb.CallerSnapshot{
			Principal: &commonpb.CallerSnapshot_AuthDisabled{AuthDisabled: &commonpb.AuthDisabledCaller{}},
		},
		ExecutionPlan: &raftcmdpb.ExecutionPlan{Attributes: plans},
	}
	if mutate != nil {
		mutate(proposal)
	}

	data, err := proto.Marshal(proposal)
	require.NoError(t, err)

	result, err := machine.ApplyEntries(context.Background(), store, &raftpb.Entry{
		Index: new(index),
		Term:  proto.Uint64(1),
		Type:  new(raftpb.EntryNormal),
		Data:  data,
	})
	require.NoError(t, err)

	return result
}

func fsmCreateLedgerOrder() *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "ledger",
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{
				AccountTypes: map[string]*commonpb.AccountType{
					"t13": {Name: "t13", Pattern: "t-13:{sub}"},
				},
			}},
		},
	}}
}

func fsmTransactionOrder(source, destination, reference string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "ledger",
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
					Reference: reference,
					Postings: []*commonpb.Posting{{
						Source: source, Destination: destination,
						Asset: "USD", Amount: commonpb.NewUint256FromUint64(5),
					}},
				}},
			}},
		},
	}}
}

func runFSMCheck(t *testing.T, store *dal.Store, attrs *attributes.Attributes) []*servicepb.CheckStoreError {
	t.Helper()

	var findings []*servicepb.CheckStoreError

	checker := NewChecker(store, attrs, logging.Testing())
	require.NoError(t, checker.Check(context.Background(), func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			findings = append(findings, e.Error)
		}
	}))

	return findings
}

func fsmSaveMetadataOrder(account, key, value string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "ledger",
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{AddMetadata: &raftcmdpb.SaveMetadataOrder{
					Target: &commonpb.Target{Target: &commonpb.Target_Account{
						Account: &commonpb.TargetAccount{Addr: account},
					}},
					Metadata: map[string]*commonpb.MetadataValue{key: commonpb.NewStringValue(value)},
				}},
			}},
		},
	}}
}

func fsmApplyOrder(apply *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger:  "ledger",
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: apply},
	}}}
}

func fsmAmountTransactionOrder(source, destination string, amount uint64) *raftcmdpb.Order {
	return fsmApplyOrder(&raftcmdpb.LedgerApplyOrder{
		Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
			Postings: []*commonpb.Posting{{
				Source: source, Destination: destination,
				Asset: "USD", Amount: commonpb.NewUint256FromUint64(amount),
			}},
		}},
	})
}
