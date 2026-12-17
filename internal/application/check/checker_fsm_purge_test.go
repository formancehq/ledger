package check

import (
	"context"
	"fmt"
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
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const fsmPurgeAuditKey = "0123456789abcdef0123456789abcdef"

type fsmPurgeNotifier struct{}

func (fsmPurgeNotifier) NotifyLogsCommitted(uint64) {}
func (fsmPurgeNotifier) NotifyConfigChanged()       {}

// newFSMPurgeMachine builds a real FSM over its own store. The testEngine
// mimic in checker_test.go reproduces WriteSet.Merge's attribute writes but
// not its ephemeral/transient purge phase, so purge assertions need the live
// apply path.
func newFSMPurgeMachine(t *testing.T) (*state.Machine, *dal.Store, *attributes.Attributes) {
	t.Helper()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meterProvider := noop.NewMeterProvider()

	store, err := dal.NewStore(t.TempDir(), logger, meterProvider.Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAuditKey}, []byte(fsmPurgeAuditKey)))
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
		fsmPurgeNotifier{},
		nil,
		fsmPurgeAuditKey,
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

type fsmCoverageItem struct {
	code byte
	key  []byte
}

// applyFSMPurgeProposal drives one proposal through the real apply path,
// resolving the execution plan the gated attribute reads need.
func applyFSMPurgeProposal(t *testing.T, machine *state.Machine, store *dal.Store, attrs *attributes.Attributes, index uint64, orders ...*raftcmdpb.Order) {
	t.Helper()
	result := applyFSMPurgeProposalResult(t, machine, store, attrs, index, orders...)
	for _, r := range result.Results {
		require.NoError(t, r.Error)
	}
}

func applyFSMPurgeProposalResult(
	t *testing.T,
	machine *state.Machine,
	store *dal.Store,
	attrs *attributes.Attributes,
	index uint64,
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
		var birthSequence uint64
		if item.code == dal.SubAttrVolume || item.code == dal.SubAttrMetadata {
			var account domain.AccountKey
			if item.code == dal.SubAttrVolume {
				var key domain.VolumeKey
				require.NoError(t, key.Unmarshal(item.key))
				account = key.AccountKey
			} else {
				var key domain.MetadataKey
				require.NoError(t, key.Unmarshal(item.key))
				account = key.AccountKey
			}
			incarnation, getErr := attrs.AccountIncarnation.Get(handle, account.Bytes())
			require.NoError(t, getErr)
			if incarnation != nil {
				birthSequence = incarnation.GetBirthSequence()
			}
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
			plan.Value = &raftcmdpb.AttributeValue{RawValue: raw, BirthSequence: birthSequence}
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

func fsmPurgeCreateLedgerOrder(persistence commonpb.AccountTypePersistence) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "ledger",
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{
				AccountTypes: map[string]*commonpb.AccountType{
					"t13": {Name: "t13", Pattern: "t-13:{sub}", Persistence: persistence},
				},
			}},
		},
	}}
}

func fsmPurgeTransactionOrder(source, destination, reference string) *raftcmdpb.Order {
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

func setupFSMTypeAdditionRetainingNormalAccount(t *testing.T) (*state.Machine, *dal.Store, *attributes.Attributes, domain.AccountKey) {
	t.Helper()
	machine, store, attrs := newFSMPurgeMachine(t)
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
	}}}
	applyFSMPurgeProposal(t, machine, store, attrs, 1, create)
	applyFSMPurgeProposal(t, machine, store, attrs, 2, fsmPurgeTransactionOrder("world", "t-13:one", "fund"))
	applyFSMPurgeProposal(t, machine, store, attrs, 3,
		fsmPurgeTransactionOrder("t-13:one", "world", "drain"),
		fsmPurgeSaveMetadataOrder("t-13:one", "owner", "old"),
	)
	account := domain.AccountKey{LedgerName: "ledger", Account: "t-13:one"}
	prior, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.NotNil(t, prior)
	require.Zero(t, prior.GetLiveVolumeCount())
	addType := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{
				Name: "clearing", Pattern: "t-13:{sub}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
			}}},
		}},
	}}}
	applyFSMPurgeProposal(t, machine, store, attrs, 4, addType)
	closed, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.True(t, prior.EqualVT(closed))
	config := store.OpenWriteSession()
	require.NoError(t, config.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
	require.NoError(t, config.Commit())

	return machine, store, attrs, account
}

func TestCheckerFSMTypeAdditionRetainsUntouchedZeroLiveAccount(t *testing.T) {
	t.Parallel()
	_, store, attrs, account := setupFSMTypeAdditionRetainingNormalAccount(t)
	var findings []*servicepb.CheckStoreError
	require.NoError(t, NewChecker(store, attrs, logging.Testing()).Check(t.Context(), func(event *servicepb.CheckStoreEvent) {
		if finding := event.GetError(); finding != nil {
			findings = append(findings, finding)
		}
	}))
	require.Empty(t, findings)
	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	log, err := query.ReadLogBySequence(t.Context(), handle, 5)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	require.Empty(t, log.GetPayload().GetApply().GetLog().GetPurgedAccounts())
	log.GetPayload().GetApply().GetLog().PurgedAccounts = []string{account.Account}
	batch := store.OpenWriteSession()
	logKey := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(5).Build()
	require.NoError(t, batch.SetProto(logKey, log))
	require.NoError(t, batch.Commit())
	findings = nil
	require.NoError(t, NewChecker(store, attrs, logging.Testing()).Check(t.Context(), func(event *servicepb.CheckStoreEvent) {
		if finding := event.GetError(); finding != nil {
			findings = append(findings, finding)
		}
	}))
	require.NotEmpty(t, findings)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_ACCOUNT_INCARNATION_MISMATCH, findings[len(findings)-1].GetErrorType())
}

func TestCheckerFSMTypeAdditionClassifiesOnLaterWrite(t *testing.T) {
	t.Parallel()
	machine, store, attrs, account := setupFSMTypeAdditionRetainingNormalAccount(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 5, fsmPurgeTransactionOrder("world", account.Account, "refund"))

	volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.Equal(t, uint64(10), volume.GetInput().GetV0())
	require.Equal(t, uint64(5), volume.GetOutput().GetV0())
	classified, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.NotNil(t, classified)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, classified.GetPersistence())
	metadataKey := domain.MetadataKey{AccountKey: account, Key: "owner"}
	metadata, err := attrs.Metadata.Get(store, metadataKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, "old", metadata.GetStringValue())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))

	applyFSMPurgeProposal(t, machine, store, attrs, 6, fsmPurgeTransactionOrder(account.Account, "world", "drain-again"))
	volume, err = attrs.Volume.Get(store, domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "").Bytes())
	require.NoError(t, err)
	require.Nil(t, volume)
	closedExisting, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.Nil(t, closedExisting)
	metadata, err = attrs.Metadata.Get(store, metadataKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, metadata)

	// The same chart still closes an account created after the type addition.
	applyFSMPurgeProposal(t, machine, store, attrs, 7, fsmPurgeTransactionOrder("world", "t-13:new", "fund-new"))
	applyFSMPurgeProposal(t, machine, store, attrs, 8, fsmPurgeTransactionOrder("t-13:new", "world", "drain-new"))
	closed, err := attrs.AccountIncarnation.Get(store, (domain.AccountKey{LedgerName: "ledger", Account: "t-13:new"}).Bytes())
	require.NoError(t, err)
	require.Nil(t, closed)
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

func TestCheckerFSMTypeAdditionClassifiesOnLaterMetadataWrite(t *testing.T) {
	t.Parallel()
	machine, store, attrs, account := setupFSMTypeAdditionRetainingNormalAccount(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 5, fsmPurgeSaveMetadataOrder(account.Account, "status", "closed"))

	incarnation, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.Nil(t, incarnation)
	volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(account.LedgerName, account.Account, "USD", "").Bytes())
	require.NoError(t, err)
	require.Nil(t, volume)
	for _, field := range []string{"owner", "status"} {
		metadata, err := attrs.Metadata.Get(store, (domain.MetadataKey{AccountKey: account, Key: field}).Bytes())
		require.NoError(t, err)
		require.Nil(t, metadata)
	}
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

func TestCheckerFSMTypeRemovalRetainsExposedNormalAccounts(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMPurgeMachine(t)
	const ledger, drained, funded = "ledger", "clearing:usd:drained", "clearing:usd:funded"
	applyFSMPurgeProposal(t, machine, store, attrs, 1, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger,
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{
				AccountTypes: map[string]*commonpb.AccountType{
					"broad":    {Name: "broad", Pattern: "clearing:{asset}:{account}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
					"specific": {Name: "specific", Pattern: "clearing:usd:{account}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL},
				},
			}},
		},
	}})
	applyFSMPurgeProposal(t, machine, store, attrs, 2,
		fsmPurgeTransactionOrder("world", drained, "fund-drained"),
		fsmPurgeTransactionOrder("world", funded, "fund-live"),
	)
	applyFSMPurgeProposal(t, machine, store, attrs, 3,
		fsmPurgeTransactionOrder(drained, "world", "drain"),
		fsmPurgeSaveMetadataOrder(drained, "owner", "old"),
	)
	drainedKey := domain.AccountKey{LedgerName: ledger, Account: drained}
	drainedVolume := domain.NewVolumeKey(ledger, drained, "USD", "")
	drainedMetadata := domain.MetadataKey{AccountKey: drainedKey, Key: "owner"}
	fundedKey := domain.AccountKey{LedgerName: ledger, Account: funded}
	zero, err := attrs.AccountIncarnation.Get(store, drainedKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, zero)
	require.Zero(t, zero.GetLiveVolumeCount())
	live, err := attrs.AccountIncarnation.Get(store, fundedKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, live)
	require.Equal(t, uint64(1), live.GetLiveVolumeCount())

	applyFSMPurgeProposal(t, machine, store, attrs, 4, &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "specific"}},
				}},
			},
		},
	})
	closed, err := attrs.AccountIncarnation.Get(store, drainedKey.Bytes())
	require.NoError(t, err)
	require.True(t, zero.EqualVT(closed))
	volume, err := attrs.Volume.Get(store, drainedVolume.Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	metadata, err := attrs.Metadata.Get(store, drainedMetadata.Bytes())
	require.NoError(t, err)
	require.Equal(t, "old", metadata.GetStringValue())
	held, err := attrs.AccountIncarnation.Get(store, fundedKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, live.GetBirthSequence(), held.GetBirthSequence())
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, held.GetPersistence())
	require.Equal(t, uint64(1), held.GetLiveVolumeCount())

	applyFSMPurgeProposal(t, machine, store, attrs, 5, fsmPurgeTransactionOrder("world", drained, "refund"))
	volume, err = attrs.Volume.Get(store, drainedVolume.Bytes())
	require.NoError(t, err)
	require.Equal(t, uint64(10), volume.GetInput().GetV0())
	require.Equal(t, uint64(5), volume.GetOutput().GetV0())
	reborn, err := attrs.AccountIncarnation.Get(store, drainedKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, zero.GetBirthSequence(), reborn.GetBirthSequence())
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, reborn.GetPersistence())

	applyFSMPurgeProposal(t, machine, store, attrs, 6,
		fsmPurgeTransactionOrder(drained, "world", "drain-later"),
		fsmPurgeTransactionOrder(funded, "world", "drain-funded-later"),
	)
	closed, err = attrs.AccountIncarnation.Get(store, drainedKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, closed)
	held, err = attrs.AccountIncarnation.Get(store, fundedKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, held)
	volume, err = attrs.Volume.Get(store, drainedVolume.Bytes())
	require.NoError(t, err)
	require.Nil(t, volume)
	metadata, err = attrs.Metadata.Get(store, drainedMetadata.Bytes())
	require.NoError(t, err)
	require.Nil(t, metadata)

	config := store.OpenWriteSession()
	require.NoError(t, config.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{
		StorageSchemaVersion: dal.CurrentStorageSchemaVersion,
	}))
	require.NoError(t, config.Commit())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

func runFSMPurgeCheck(t *testing.T, store *dal.Store, attrs *attributes.Attributes) []*servicepb.CheckStoreError {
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

// setupPurgedTransientCell funds and drains t-13:98 inside one proposal, so the
// transient cell exists mid-batch and the FSM purges it at the boundary.
func setupPurgedTransientCell(t *testing.T) (*dal.Store, *attributes.Attributes) {
	t.Helper()

	machine, store, attrs := newFSMPurgeMachine(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 1,
		fsmPurgeCreateLedgerOrder(commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT))
	applyFSMPurgeProposal(t, machine, store, attrs, 2,
		fsmPurgeTransactionOrder("world", "t-13:98", "fund"),
		fsmPurgeTransactionOrder("t-13:98", "world", "drain"))
	require.NoError(t, store.Flush())

	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	volume, err := attrs.Volume.Get(handle, domain.NewVolumeKey("ledger", "t-13:98", "USD", "").Bytes())
	require.NoError(t, err)
	require.Nil(t, volume, "the transient cell must be purged by live apply")
	require.NoError(t, handle.Close())

	return store, attrs
}

func TestCheckerFSMTransientPurgeIsClean(t *testing.T) {
	t.Parallel()

	store, attrs := setupPurgedTransientCell(t)
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

// A drained transient cell the FSM failed to delete may sit at input == output
// with non-zero limbs or at an explicit zero; the replay expects no row at all,
// so either must be reported.
func TestCheckerFSMRejectsStrandedTransientVolume(t *testing.T) {
	t.Parallel()

	for name, stranded := range map[string]*raftcmdpb.VolumePair{
		"balanced": {Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)},
		"zero":     {Input: commonpb.NewUint256FromUint64(0), Output: commonpb.NewUint256FromUint64(0)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store, attrs := setupPurgedTransientCell(t)

			batch := store.OpenWriteSession()
			_, err := attrs.Volume.Set(batch, domain.NewVolumeKey("ledger", "t-13:98", "USD", "").Bytes(), stranded)
			require.NoError(t, err)
			require.NoError(t, batch.Commit())
			require.NoError(t, store.Flush())

			findings := runFSMPurgeCheck(t, store, attrs)

			var found bool
			for _, finding := range findings {
				if finding.GetErrorType() == servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH &&
					finding.GetAccount() == "t-13:98" && finding.GetAsset() == "USD" {
					found = true

					break
				}
			}

			require.True(t, found, "checker must reject a stranded transient volume row: %v", findings)
		})
	}
}

// A purged volume cell says nothing about the account's metadata: a row the
// audit never wrote must be reported even on an otherwise-dormant account.
func TestCheckerFSMRejectsForgedMetadataOnPurgedTransientAccount(t *testing.T) {
	t.Parallel()

	store, attrs := setupPurgedTransientCell(t)

	batch := store.OpenWriteSession()
	metadataKey := domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "t-13:98"},
		Key:        "injected",
	}
	_, err := attrs.Metadata.Set(batch, metadataKey.Bytes(), commonpb.NewStringValue("forged"))
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	require.NoError(t, store.Flush())

	findings := runFSMPurgeCheck(t, store, attrs)

	var found bool
	for _, finding := range findings {
		if finding.GetErrorType() == servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH &&
			finding.GetAccount() == "t-13:98" {
			found = true

			break
		}
	}

	require.True(t, found, "checker must reject metadata forged onto a purged transient account: %v", findings)
}

// Control: audited metadata on an ephemeral account whose only cell was purged
// is legitimate and must compare clean.
func TestCheckerFSMEphemeralCellPurgeKeepsAuditedMetadataClean(t *testing.T) {
	t.Parallel()

	machine, store, attrs := newFSMPurgeMachine(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 1,
		fsmPurgeCreateLedgerOrder(commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL))
	applyFSMPurgeProposal(t, machine, store, attrs, 2,
		fsmPurgeTransactionOrder("world", "t-13:98", "fund"))
	applyFSMPurgeProposal(t, machine, store, attrs, 3,
		fsmPurgeSaveMetadataOrder("t-13:98", "owner", "alice"))
	applyFSMPurgeProposal(t, machine, store, attrs, 4,
		fsmPurgeTransactionOrder("t-13:98", "world", "drain"))
	require.NoError(t, store.Flush())

	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

func TestCheckerFSMTransientOwnerFollowsFinalMetadata(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMPurgeMachine(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 1,
		fsmPurgeCreateLedgerOrder(commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT))
	account := domain.AccountKey{LedgerName: "ledger", Account: "t-13:one"}
	save := func() *raftcmdpb.Order { return fsmPurgeSaveMetadataOrder(account.Account, "status", "open") }
	remove := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: account.LedgerName,
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{
					Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: account.Account}}},
					Key:    "status",
				}},
			}},
		},
	}}
	config := store.OpenWriteSession()
	require.NoError(t, config.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{
		StorageSchemaVersion: dal.CurrentStorageSchemaVersion,
	}))
	require.NoError(t, config.Commit())

	applyFSMPurgeProposal(t, machine, store, attrs, 2, save(), remove)
	owner, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.Nil(t, owner)
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))

	applyFSMPurgeProposal(t, machine, store, attrs, 3, save())
	owner, err = attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.NotNil(t, owner)
	require.Nil(t, owner.GetInsertedAt())
	require.Nil(t, owner.GetUpdatedAt())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

func TestCheckerFSMTypeChangesPreserveExistingLifetime(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMPurgeMachine(t)
	const ledger = "ledger"
	account := domain.AccountKey{LedgerName: ledger, Account: "clearing:one"}
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
	}}}
	applyFSMPurgeProposal(t, machine, store, attrs, 1, create)
	applyFSMPurgeProposal(t, machine, store, attrs, 2, fsmPurgeTransactionOrder("world", account.Account, "fund"))
	before, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.NotNil(t, before)

	add := func(name, pattern string, persistence commonpb.AccountTypePersistence) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{
					AccountType: &commonpb.AccountType{Name: name, Pattern: pattern, Persistence: persistence},
				}},
			}},
		}}}
	}
	broad := add("broad", "clearing:{id}", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)
	specific := add("specific", account.Account, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL)
	applyFSMPurgeProposal(t, machine, store, attrs, 3, broad, specific)
	actual, err := attrs.AccountIncarnation.Get(store, account.Bytes())
	require.NoError(t, err)
	require.True(t, before.EqualVT(actual))
	config := store.OpenWriteSession()
	require.NoError(t, config.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{
		StorageSchemaVersion: dal.CurrentStorageSchemaVersion,
	}))
	require.NoError(t, config.Commit())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

func fsmPurgeSaveMetadataOrder(account, key, value string) *raftcmdpb.Order {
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

func TestCheckerFSMMetadataClosureWithResidualVolumeCount(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMPurgeMachine(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 1, createLedgerOrder("ledger"))
	applyFSMPurgeProposal(t, machine, store, attrs, 2, fsmPurgeTransactionOrder("world", "clearing:one", "fund"))
	applyFSMPurgeProposal(t, machine, store, attrs, 3, fsmPurgeTransactionOrder("clearing:one", "world", "drain"))
	applyFSMPurgeProposal(t, machine, store, attrs, 4, addAccountTypeOrder("ledger", "clearing", "clearing:{id}", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL))
	result := applyFSMPurgeProposalResult(t, machine, store, attrs, 5, fsmPurgeSaveMetadataOrder("clearing:one", "owner", "alice"))
	require.NoError(t, result.Results[0].Error)
	closing := result.Results[0].Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog()
	require.Equal(t, []string{"clearing:one"}, closing.GetPurgedAccounts())
	require.NoError(t, store.Flush())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs), "usage-only closure annotations must not change the business-log comparison")
}

// A drain and re-fund must create the same lifetimes whether the orders are
// submitted atomically together or divided at the zero-balance boundary.
func TestCheckerFSMEphemeralLifecycleIndependentOfBatchBoundaries(t *testing.T) {
	t.Parallel()
	for _, batchSize := range []int{100, 50, 1} {
		t.Run(fmt.Sprintf("batch_%d", batchSize), func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newFSMPurgeMachine(t)
			applyFSMPurgeProposal(t, machine, store, attrs, 1, fsmPurgeCreateLedgerOrder(commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL))
			applyFSMPurgeProposal(t, machine, store, attrs, 2, fsmPurgeTransactionOrder("world", "t-13:one", "initial"), fsmPurgeSaveMetadataOrder("t-13:one", "owner", "old"))
			key := domain.AccountKey{LedgerName: "ledger", Account: "t-13:one"}
			prior, err := attrs.AccountIncarnation.Get(store, key.Bytes())
			require.NoError(t, err)
			orders := make([]*raftcmdpb.Order, 100)
			for i := range orders {
				source, destination := "world", "t-13:unrelated"
				if i == 49 {
					source, destination = "t-13:one", "world"
				}
				if i == 50 {
					source, destination = "world", "t-13:one"
				}
				orders[i] = fsmPurgeTransactionOrder(source, destination, fmt.Sprintf("tx-%d", i))
			}
			orders[49].GetLedgerScoped().GetApply().GetCreateTransaction().Timestamp = &commonpb.Timestamp{Data: 50}
			orders[50].GetLedgerScoped().GetApply().GetCreateTransaction().Timestamp = &commonpb.Timestamp{Data: 1000}
			index := uint64(3)
			for start := 0; start < len(orders); start += batchSize {
				applyFSMPurgeProposal(t, machine, store, attrs, index, orders[start:min(start+batchSize, len(orders))]...)
				index++
			}
			current, err := attrs.AccountIncarnation.Get(store, key.Bytes())
			require.NoError(t, err)
			require.NotNil(t, current)
			require.Greater(t, current.GetBirthSequence(), prior.GetBirthSequence())
			require.Equal(t, uint64(1000), current.GetFirstUsage().GetData(), "a closed incarnation's earlier usage cannot leak into the re-funded lifetime")
			require.Equal(t, uint64(54), current.GetBirthSequence(), "birth belongs to the re-funding order, independent of proposal boundaries")
			require.Equal(t, uint64(1), current.GetVolumeCount())
			require.Equal(t, uint64(1), current.GetLiveVolumeCount())
			volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(key.LedgerName, key.Account, "USD", "").Bytes())
			require.NoError(t, err)
			require.NotNil(t, volume)
			require.Equal(t, "5", volume.GetInput().ToBigInt().String())
			require.Zero(t, volume.GetOutput().ToBigInt().Sign())
			metadata, err := attrs.Metadata.Get(store, (domain.MetadataKey{AccountKey: key, Key: "owner"}).Bytes())
			require.NoError(t, err)
			require.Nil(t, metadata)
			config := store.OpenWriteSession()
			require.NoError(t, config.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
			require.NoError(t, config.Commit())
			require.NoError(t, store.Flush())
			require.Empty(t, runFSMPurgeCheck(t, store, attrs))
		})
	}
}

func TestCheckerFSMOrderedPersistenceSurvivesChartChanges(t *testing.T) {
	t.Parallel()
	for _, normalFirst := range []bool{false, true} {
		for _, grouped := range []bool{false, true} {
			t.Run(fmt.Sprintf("normal_first=%t/grouped=%t", normalFirst, grouped), func(t *testing.T) {
				t.Parallel()
				initial, next := commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
				if normalFirst {
					initial, next = next, initial
				}
				machine, store, attrs := newFSMPurgeMachine(t)
				applyFSMPurgeProposal(t, machine, store, attrs, 1, fsmPurgeCreateLedgerOrder(initial))
				remove := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "t13"}}}}}}}
				replacement := addAccountTypeOrder("ledger", "replacement", "t-13:{sub}", next)
				orders := []*raftcmdpb.Order{fsmPurgeTransactionOrder("world", "t-13:one", "first")}
				if normalFirst {
					orders = append(orders, remove, replacement, fsmPurgeTransactionOrder("world", "t-13:one", "second"))
				} else {
					orders = append(orders, fsmPurgeTransactionOrder("t-13:one", "world", "drain"), remove, replacement)
				}
				rejected := grouped && normalFirst
				switch {
				case rejected:
					result := applyFSMPurgeProposalResult(t, machine, store, attrs, 2, orders...)
					require.Len(t, result.Results, 1)
					var nonzero *domain.ErrTransientAccountNonZero
					require.ErrorAs(t, result.Results[0].Error, &nonzero)
					require.Equal(t, []domain.AccountAssetKey{{Account: "t-13:one", Asset: "USD"}}, nonzero.Accounts)
				case grouped:
					applyFSMPurgeProposal(t, machine, store, attrs, 2, orders...)
				case !normalFirst:
					// TRANSIENT's zero-at-batch-end requirement deliberately keeps
					// its funding and draining in one atomic batch.
					applyFSMPurgeProposal(t, machine, store, attrs, 2, orders[:2]...)
					applyFSMPurgeProposal(t, machine, store, attrs, 3, orders[2:]...)
				default:
					for i, order := range orders {
						applyFSMPurgeProposal(t, machine, store, attrs, uint64(i+2), order)
					}
				}
				key := domain.AccountKey{LedgerName: "ledger", Account: "t-13:one"}
				volume, err := attrs.Volume.Get(store, domain.NewVolumeKey(key.LedgerName, key.Account, "USD", "").Bytes())
				require.NoError(t, err)
				if rejected || !normalFirst && !grouped {
					require.Nil(t, volume)
				} else {
					require.NotNil(t, volume)
					if normalFirst {
						require.Equal(t, "10", volume.GetInput().ToBigInt().String())
					} else {
						require.Equal(t, "5", volume.GetInput().ToBigInt().String())
						require.Equal(t, "5", volume.GetOutput().ToBigInt().String())
					}
				}
				config := store.OpenWriteSession()
				require.NoError(t, config.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
				require.NoError(t, config.Commit())
				require.Empty(t, runFSMPurgeCheck(t, store, attrs))
			})
		}
	}
}

func TestCheckerFSMTransientZeroOverlaySurvivesEphemeralConversion(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMPurgeMachine(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 1, fsmPurgeCreateLedgerOrder(commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT))
	remove := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "t13"}}}}}}}
	fund := fsmPurgeTransactionOrder("world", "t-13:one", "fund-after-conversion")
	fund.GetLedgerScoped().GetApply().GetCreateTransaction().Postings[0].Amount = commonpb.NewUint256FromUint64(2)
	applyFSMPurgeProposal(t, machine, store, attrs, 2,
		fsmPurgeTransactionOrder("world", "t-13:one", "transient-fund"),
		fsmPurgeTransactionOrder("t-13:one", "world", "transient-drain"),
		remove, addAccountTypeOrder("ledger", "replacement", "t-13:{sub}", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL), fund,
	)
	volume, err := attrs.Volume.Get(store, domain.NewVolumeKey("ledger", "t-13:one", "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.Equal(t, "7", volume.GetInput().ToBigInt().String())
	require.Equal(t, "5", volume.GetOutput().ToBigInt().String())
	config := store.OpenWriteSession()
	require.NoError(t, config.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
	require.NoError(t, config.Commit())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}

func TestCheckerFSMPersistedTransientDrainResetsBeforeEphemeralConversion(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newFSMPurgeMachine(t)
	remove := func(name string) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: name}}}}}}}
	}
	applyFSMPurgeProposal(t, machine, store, attrs, 1, fsmPurgeCreateLedgerOrder(commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL))
	applyFSMPurgeProposal(t, machine, store, attrs, 2, fsmPurgeTransactionOrder("world", "t-13:one", "normal-fund"))
	applyFSMPurgeProposal(t, machine, store, attrs, 3, remove("t13"), addAccountTypeOrder("ledger", "transient", "t-13:{sub}", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT))
	fund := fsmPurgeTransactionOrder("world", "t-13:one", "fund-after-conversion")
	fund.GetLedgerScoped().GetApply().GetCreateTransaction().Postings[0].Amount = commonpb.NewUint256FromUint64(2)
	applyFSMPurgeProposal(t, machine, store, attrs, 4,
		fsmPurgeTransactionOrder("t-13:one", "world", "transient-drain"),
		remove("transient"), addAccountTypeOrder("ledger", "ephemeral", "t-13:{sub}", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL), fund,
	)
	volume, err := attrs.Volume.Get(store, domain.NewVolumeKey("ledger", "t-13:one", "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.Equal(t, "2", volume.GetInput().ToBigInt().String(), "a previously persisted cell is purged when it drains")
	require.Zero(t, volume.GetOutput().ToBigInt().Sign())
	config := store.OpenWriteSession()
	require.NoError(t, config.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
	require.NoError(t, config.Commit())
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))
}
