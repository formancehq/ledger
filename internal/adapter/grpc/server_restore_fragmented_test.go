package grpc

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check"
	"github.com/formancehq/ledger/v3/internal/application/logintegrity"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
	"github.com/formancehq/ledger/v3/internal/storage/transactionrecord"
)

func TestFinalizeRestore_FragmentedSecondCheckpointParity(t *testing.T) {
	t.Parallel()

	const auditKey = "0123456789abcdef0123456789abcdef"
	const ledger = "delta-ledger"
	source, err := dal.OpenDirect(filepath.Join(t.TempDir(), "source"), noopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	machine := strictSigningRestoreMachine(t, source, auditKey)
	seed := source.OpenWriteSession()
	defer func() { require.NoError(t, seed.Cancel()) }()
	require.NoError(t, seed.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAuditKey}, []byte(auditKey)))
	require.NoError(t, seed.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{
		StorageSchemaVersion: logrecord.SigningFragmentsStorageSchema, ClusterId: "source-cluster", NodeId: 10,
	}))
	require.NoError(t, seed.PublishFragmentedStorage())
	require.NoError(t, state.SaveClusterPolicy(seed, &commonpb.ClusterPolicy{
		Revision: 1, QueryCheckpointLimit: 10,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
	}))
	require.NoError(t, seed.Commit())
	require.NoError(t, state.NewRecovery(machine, source).RecoverState())

	apply := func(m *state.Machine, store *dal.Store, index uint64, coverage *plan.Coverage, order *raftcmdpb.Order) {
		t.Helper()
		executionPlan := &raftcmdpb.ExecutionPlan{}
		if coverage != nil {
			// This fixture has a single order: all its plan entries are
			// authorized for that order.
			builder := plan.NewBuilder(node.NewIndexTracker(index), m.Registry.Cache, m.Registry.Attrs, store, nil, logging.Testing(), 0)
			build, err := builder.Build(coverage, nil)
			defer build.ReleaseLoaders()
			require.NoError(t, err)
			executionPlan = build.ExecutionPlan
			require.LessOrEqual(t, len(executionPlan.GetAttributes()), 8)
			order.Technical = &raftcmdpb.OrderTechnical{CoverageBits: []byte{^byte(0) >> (8 - len(executionPlan.GetAttributes()))}}
		}
		data, err := proto.Marshal(&raftcmdpb.Proposal{
			Id: index, Date: &commonpb.Timestamp{Data: 1700000000 + index}, Orders: []*raftcmdpb.Order{order},
			CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterConfig), ExecutionPlan: executionPlan,
		})
		require.NoError(t, err)
		result, err := m.ApplyEntries(t.Context(), store, &raftpb.Entry{
			Index: new(index), Term: proto.Uint64(1), Type: new(raftpb.EntryNormal), Data: data,
		})
		require.NoError(t, err)
		require.Len(t, result.Results, 1)
		require.NoError(t, result.Results[0].Error)
	}
	register := func(id, parent string) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{
				KeyId: id, ParentKeyId: parent, PublicKey: make([]byte, 32),
			}},
		}}}
	}
	apply(machine, source, 1, nil, register("root", ""))
	const descendants = 192
	for i := range descendants {
		apply(machine, source, uint64(i+2), nil, register(fmt.Sprintf("child-%096d", i), "root"))
	}
	first, err := source.CreateTemporaryCheckpoint("fragmented-first")
	require.NoError(t, err)
	require.DirExists(t, first)

	key := (domain.LedgerKey{Name: ledger}).Bytes()
	coverage := plan.NewCoverage()
	coverage.Add(dal.SubAttrLedger, key)
	apply(machine, source, descendants+2, coverage, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
			CreateLedger: &raftcmdpb.CreateLedgerOrder{AccountTypes: map[string]*commonpb.AccountType{
				"users": {Name: "users", Pattern: "users:{id}"},
			}},
		}},
	}})
	tx := domain.TransactionKey{LedgerName: ledger, ID: 1}
	posting := &commonpb.Posting{Source: "world", Destination: "users:alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(5)}
	txCoverage := plan.NewCoverage()
	txCoverage.Add(dal.SubAttrLedger, key)
	txCoverage.Add(dal.SubAttrBoundary, key)
	for _, account := range []string{"world", "users:alice"} {
		txCoverage.Add(dal.SubAttrVolume, domain.NewVolumeKey(ledger, account, "USD", "").Bytes())
	}
	app := func(order *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: order}},
		}}
	}
	apply(machine, source, descendants+3, txCoverage, app(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
		CreateTransaction: &raftcmdpb.CreateTransactionOrder{
			Postings: []*commonpb.Posting{posting},
			Metadata: commonpb.MetadataFromGoMap(map[string]string{"remove": "before", "keep": "unchanged"}),
		},
	}}))
	txCoverage = plan.NewCoverage()
	txCoverage.Add(dal.SubAttrLedger, key)
	txCoverage.Add(dal.SubAttrBoundary, key)
	txCoverage.Add(dal.SubAttrTransaction, tx.Bytes())
	target := &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: tx.ID}}
	remove := func(field string) *raftcmdpb.Order {
		return app(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{
			DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{Target: target, Key: field},
		}})
	}
	apply(machine, source, descendants+4, txCoverage, remove("remove"))
	apply(machine, source, descendants+5, txCoverage, app(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{
		AddMetadata: &raftcmdpb.SaveMetadataOrder{Target: target, Metadata: commonpb.MetadataFromGoMap(map[string]string{"new": "checkpoint"})},
	}}))
	const last = descendants + 6
	apply(machine, source, last, nil, &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_RevokeSigningKey{RevokeSigningKey: &raftcmdpb.RevokeSigningKeyOrder{KeyId: "root", Cascade: true}},
	}}})
	second, err := source.CreateTemporaryCheckpoint("fragmented-second")
	require.NoError(t, err)

	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	t.Cleanup(server.Shutdown)
	require.NoError(t, dal.HardLink(second, server.stagingDir()))
	staging, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.stagingStore, server.downloaded, server.validated = staging, true, true
	_, err = server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.NoError(t, err)
	checkpoint, err := dal.OpenDirect(filepath.Join(server.dataDir, "checkpoints", "0"), noopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, checkpoint.Close()) })

	layout, err := dal.ReadStorageLayout(checkpoint)
	require.NoError(t, err)
	require.Equal(t, dal.FragmentedStorageLayout, layout)
	cfg, err := query.ReadPersistedConfig(checkpoint)
	require.NoError(t, err)
	require.Nil(t, cfg, "source identity must not travel with the physical layout")

	logs := func(store *dal.Store) (logintegrity.RangeDigest, *commonpb.Log) {
		t.Helper()
		reader, err := store.NewReadHandle()
		require.NoError(t, err)
		defer func() { require.NoError(t, reader.Close()) }()
		lastLog, err := query.ReadLastLog(reader)
		require.NoError(t, err)
		require.Len(t, lastLog.GetPayload().GetRevokeSigningKey().GetCascadedKeyIds(), descendants)
		rawKey := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(lastLog.GetSequence()).Build()
		raw, err := dal.GetValue(reader, rawKey)
		require.NoError(t, err)
		_, split, err := logrecord.DecodeSigningCascade(raw)
		require.NoError(t, err)
		require.True(t, split, "the second checkpoint must carry a real fragmented log")
		digest, err := logintegrity.DigestRange(t.Context(), reader, 1, lastLog.GetSequence())
		require.NoError(t, err)

		return digest, lastLog
	}
	sourceDigest, sourceLog := logs(source)
	restoreDigest, restoreLog := logs(checkpoint)
	require.Equal(t, sourceDigest, restoreDigest)
	require.True(t, sourceLog.EqualVT(restoreLog))
	sourceInfo, err := query.GetLedgerByNameFromStore(t.Context(), source, ledger)
	require.NoError(t, err)
	restoreInfo, err := query.GetLedgerByNameFromStore(t.Context(), checkpoint, ledger)
	require.NoError(t, err)
	require.True(t, sourceInfo.EqualVT(restoreInfo))
	require.Equal(t, "users:{id}", restoreInfo.GetAccountTypes()["users"].GetPattern())

	originalTx, err := query.ReadCanonicalTransactionFromStore(t.Context(), source, tx.Bytes())
	require.NoError(t, err)
	restoredTx, err := query.ReadCanonicalTransactionFromStore(t.Context(), checkpoint, tx.Bytes())
	require.NoError(t, err)
	require.True(t, originalTx.EqualVT(restoredTx))
	require.Equal(t, commonpb.MetadataFromGoMap(map[string]string{"keep": "unchanged", "new": "checkpoint"}), restoredTx.GetMetadata())
	txHeader, err := transactionrecord.ReadHeader(checkpoint, tx.Bytes())
	require.NoError(t, err)
	require.True(t, txHeader.Split)
	require.Empty(t, txHeader.State.GetMetadata())

	runCheck := func() {
		t.Helper()
		var findings []*servicepb.CheckStoreError
		checker := check.NewChecker(checkpoint, attributes.New(), logging.Testing())
		require.NoError(t, checker.Check(t.Context(), func(event *servicepb.CheckStoreEvent) {
			if finding := event.GetError(); finding != nil {
				findings = append(findings, finding)
			}
		}))
		require.Empty(t, findings)
	}
	runCheck()

	// Restore cleared the cache. Use the normal plan resolver against the
	// restored attribute fragments, then commit a policy update to prove the
	// recovered writer uses the checkpoint's format.
	restored := strictSigningRestoreMachine(t, checkpoint, "")
	require.NoError(t, state.NewRecovery(restored, checkpoint).RecoverState())
	coverage.Add(dal.SubAttrBoundary, key)
	apply(restored, checkpoint, restored.State.LastAppliedIndex+1, coverage, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: ledger, Payload: &raftcmdpb.LedgerScopedOrder_Apply{
			Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{
				RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{Name: "users"},
			}},
		}},
	}})
	owner, err := policyrecord.OwnerKey(policyrecord.Canonical, ledger)
	require.NoError(t, err)
	raw, err := dal.GetValue(checkpoint, owner)
	require.NoError(t, err)
	_, split, err := policyrecord.Decode(raw)
	require.NoError(t, err)
	require.True(t, split)
	after, err := query.GetLedgerByNameFromStore(t.Context(), checkpoint, ledger)
	require.NoError(t, err)
	require.Empty(t, after.GetAccountTypes())
	// The cold resolver must reassemble the fields before the Raft processor
	// checks whether this field exists.
	apply(restored, checkpoint, restored.State.LastAppliedIndex+1, txCoverage, remove("new"))
	updated, err := query.ReadCanonicalTransactionFromStore(t.Context(), checkpoint, tx.Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.MetadataFromGoMap(map[string]string{"keep": "unchanged"}), updated.GetMetadata())

	runCheck()
}

func TestFinalizeRestore_RejectsUnpublishedStorageLayout(t *testing.T) {
	t.Parallel()

	server := stagedFinalizationServer(t)
	batch := server.stagingStore.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobFragmentedStorageMigration}, []byte{1}))
	require.NoError(t, batch.Commit())
	_, err := server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.ErrorContains(t, err, "migration is still in progress")
	marker, err := node.ReadRestoredMarker(server.dataDir)
	require.NoError(t, err)
	require.Nil(t, marker)
	progress, err := dal.GetValue(server.stagingStore, []byte{dal.ZoneGlobal, dal.SubGlobFragmentedStorageMigration})
	require.NoError(t, err)
	require.Equal(t, []byte{1}, progress)
}
