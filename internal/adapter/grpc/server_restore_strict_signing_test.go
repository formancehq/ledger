package grpc

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type strictSigningRestoreNotifier struct{}

func (strictSigningRestoreNotifier) NotifyLogsCommitted(uint64) {}
func (strictSigningRestoreNotifier) NotifyConfigChanged()       {}

func strictSigningRestoreMachine(t *testing.T, store *dal.Store, auditKey string) *state.Machine {
	m, _ := strictSigningRestoreMachineWithKeys(t, store, auditKey)

	return m
}

func strictSigningRestoreMachineWithKeys(t *testing.T, store *dal.Store, auditKey string) (*state.Machine, *keystore.KeyStore) {
	t.Helper()
	meter := noop.NewMeterProvider()
	c, err := cache.New(1000, meter.Meter("strict-signing-restore"))
	require.NoError(t, err)
	registry := state.NewStateRegistry(c, attributes.New())
	keys := keystore.NewKeyStore()
	m, err := state.NewMachine(logging.Testing(), registry,
		state.NewCacheSnapshotter(logging.Testing(), registry, nil), store,
		dal.NewSentinelFactory(store, false), meter, keys,
		state.NewSharedState(), strictSigningRestoreNotifier{}, nil, auditKey, 0,
		func(*raftpb.Entry, *dal.WriteSession) error { return nil }, state.NoopCapabilityPolicyCommitHandler)
	require.NoError(t, err)

	return m, keys
}

func TestFinalizeRestore_StrictSigningSecondCheckpointParity(t *testing.T) {
	t.Parallel()
	const auditKey = "0123456789abcdef0123456789abcdef"
	source, err := dal.OpenDirect(filepath.Join(t.TempDir(), "source"), noopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	seed := source.OpenWriteSession()
	require.NoError(t, seed.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAuditKey}, []byte(auditKey)))
	require.NoError(t, seed.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig},
		&commonpb.PersistedConfig{ClusterId: "source-cluster", StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
	require.NoError(t, seed.Commit())
	machine := strictSigningRestoreMachine(t, source, auditKey)
	machine.State.UpdateClusterPolicy(&commonpb.ClusterPolicy{
		Revision: 1, QueryCheckpointLimit: 10,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
	})
	register := func(id, parent string, material []byte) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{
				KeyId: id, ParentKeyId: parent, PublicKey: material,
			}},
		}}}
	}
	revoke := func(id string) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RevokeSigningKey{RevokeSigningKey: &raftcmdpb.RevokeSigningKeyOrder{KeyId: id}},
		}}}
	}
	proposal := func(id uint64, strict bool, orders ...*raftcmdpb.Order) *raftcmdpb.Proposal {
		p := &raftcmdpb.Proposal{Id: id, Orders: orders, Date: &commonpb.Timestamp{Data: 1700000000 + id},
			ExecutionPlan: &raftcmdpb.ExecutionPlan{}, CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterConfig)}
		if strict {
			p.RequiredCapabilities = []uint32{uint32(capabilities.StrictSigningKeyCreate)}
		}

		return p
	}
	apply := func(m *state.Machine, store *dal.Store, index uint64, p *raftcmdpb.Proposal) state.ApplyResult {
		t.Helper()
		data, marshalErr := proto.Marshal(p)
		require.NoError(t, marshalErr)
		result, applyErr := m.ApplyEntries(context.Background(), store, &raftpb.Entry{
			Index: new(index), Term: proto.Uint64(1), Type: new(raftpb.EntryNormal), Data: data,
		})
		require.NoError(t, applyErr)
		require.Len(t, result.Results, 1)

		return result.Results[0]
	}
	original := bytes.Repeat([]byte{0x11}, 32)
	replacement := bytes.Repeat([]byte{0x22}, 32)
	require.NoError(t, apply(machine, source, 1, proposal(1, false, register("root-a", "", original))).Error)
	require.NoError(t, apply(machine, source, 2, proposal(2, false, register("root-b", "", original))).Error)
	require.NoError(t, apply(machine, source, 3, proposal(3, false, register("target", "root-a", original))).Error)
	first, err := source.CreateTemporaryCheckpoint("strict-first")
	require.NoError(t, err)
	require.DirExists(t, first)
	rejected := proposal(4, true, register("staged", "root-a", original), register("target", "root-b", replacement))
	rejected.Idempotency = &commonpb.Idempotency{Key: "strict-restore-failure"}
	failure := apply(machine, source, 4, rejected)
	var duplicate *domain.ErrSigningKeyAlreadyExists
	require.ErrorAs(t, failure.Error, &duplicate)
	require.Empty(t, failure.Logs)
	require.True(t, failure.AuditEntryWritten)
	require.NoError(t, apply(machine, source, 5, proposal(5, true,
		revoke("target"), register("target", "root-b", replacement))).Error)

	// FinalizeRestore is the production path: it prepares the second checkpoint,
	// publishes it as the destination store, and writes the RESTORED marker.
	server := NewRestoreServiceServer(t.TempDir(), "target-cluster", 1, noopLogger{})
	t.Cleanup(server.Shutdown)
	second, err := source.CreateTemporaryCheckpoint("strict-second")
	require.NoError(t, err)
	require.NoError(t, dal.HardLink(second, server.stagingDir()))
	staging, err := dal.OpenDirect(server.stagingDir(), noopLogger{})
	require.NoError(t, err)
	server.stagingStore = staging
	server.downloaded = true
	_, err = server.FinalizeRestore(t.Context(), &restorepb.FinalizeRestoreRequest{})
	require.NoError(t, err)
	checkpoint, err := dal.OpenDirect(filepath.Join(server.dataDir, "checkpoints", "0"), noopLogger{})
	require.NoError(t, err)
	defer func() { require.NoError(t, checkpoint.Close()) }()
	handle, err := checkpoint.NewDirectReadHandle()
	require.NoError(t, err)
	keys, malformed, err := query.ReadSigningKeys(handle)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	require.Empty(t, malformed)
	require.NotContains(t, keys, "staged")
	require.Equal(t, query.SigningKeyEntry{PublicKey: replacement, ParentKeyID: "root-b"}, keys["target"])
	var findings []*servicepb.CheckStoreError
	checker := check.NewChecker(checkpoint, attributes.New(), logging.Testing())
	require.NoError(t, checker.Check(t.Context(), func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			findings = append(findings, e.Error)
		}
	}))
	require.Empty(t, findings)
	restored := strictSigningRestoreMachine(t, checkpoint, "")
	require.NoError(t, state.NewRecovery(restored, checkpoint).RecoverState())
	replay := apply(restored, checkpoint, restored.State.LastAppliedIndex+1, rejected)
	require.True(t, replay.Replayed)
	require.False(t, replay.AuditEntryWritten)
	var frozen *domain.ReplayedFailure
	require.True(t, errors.As(replay.Error, &frozen))
	require.Equal(t, "SIGNING_KEY_ALREADY_EXISTS", commonpb.FailureDetailsCode(frozen.FailureDetails()))
}
