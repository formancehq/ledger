package backup

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestBackup_StrictSigningRegistrationSurvivesRecoveryAndSecondCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	storage := newInMemoryBackupStorage()
	source, sourceStore, _ := newCreationTestMachine(t)
	original := bytes.Repeat([]byte{0x11}, 32)
	replacement := bytes.Repeat([]byte{0x22}, 32)
	bad := bytes.Repeat([]byte{0x33}, 32)
	staged := bytes.Repeat([]byte{0x44}, 32)

	applySigningEntry(t, source, sourceStore, 1, signingRegisterOrder("root-a", original, ""))
	applySigningEntry(t, source, sourceStore, 2, signingRegisterOrder("root-b", original, ""))
	applySigningEntry(t, source, sourceStore, 3, signingRegisterOrder("target", original, "root-a"))
	require.NoError(t, sourceStore.Flush())
	_, err := RunBackup(ctx, logging.Testing(), sourceStore, storage, "strict-signing", "full")
	require.NoError(t, err)

	apply := func(machine *state.Machine, store *dal.Store, index uint64, proposal *raftcmdpb.Proposal) state.ApplyResult {
		t.Helper()
		data, marshalErr := proto.Marshal(proposal)
		require.NoError(t, marshalErr)
		result, applyErr := machine.ApplyEntries(ctx, store, &raftpb.Entry{
			Index: new(index), Term: proto.Uint64(1), Type: new(raftpb.EntryNormal), Data: data,
		})
		require.NoError(t, applyErr)
		require.Len(t, result.Results, 1)

		return result.Results[0]
	}
	proposal := func(id uint64, orders ...*raftcmdpb.Order) *raftcmdpb.Proposal {
		return &raftcmdpb.Proposal{
			Id: id, Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: orders}}, Date: &commonpb.Timestamp{Data: 1700000000 + id},
			ExecutionPlan:        &raftcmdpb.ExecutionPlan{},
			CallerSnapshot:       commands.SystemCallerSnapshot(commands.ComponentClusterConfig),
			RequiredCapabilities: []uint32{uint32(capabilities.StrictSigningKeyCreate)},
		}
	}
	readKeys := func(store *dal.Store) map[string]query.SigningKeyEntry {
		t.Helper()
		handle, readErr := store.NewDirectReadHandle()
		require.NoError(t, readErr)
		defer func() { require.NoError(t, handle.Close()) }()
		keys, malformed, readErr := query.ReadSigningKeys(handle)
		require.NoError(t, readErr)
		require.Empty(t, malformed)

		return keys
	}

	// The first order stages a key, but the duplicate makes the entire marked
	// proposal fail before any signing-key row or successful log is committed.
	rejectedProposal := proposal(4,
		signingRegisterOrder("staged", staged, "root-a"),
		signingRegisterOrder("target", bad, "root-b"),
	)
	rejectedProposal.Idempotency = &commonpb.Idempotency{Key: "strict-duplicate"}
	rejected := apply(source, sourceStore, 4, rejectedProposal)
	var duplicate *domain.ErrSigningKeyAlreadyExists
	require.ErrorAs(t, rejected.Error, &duplicate)
	require.True(t, rejected.AuditEntryWritten)
	require.Empty(t, rejected.Logs)
	require.NotContains(t, readKeys(sourceStore), "staged")
	require.Equal(t, query.SigningKeyEntry{PublicKey: original, ParentKeyID: "root-a"}, readKeys(sourceStore)["target"])
	require.NotNil(t, lastAuditForKeyTest(t, sourceStore).GetFailure())
	require.Equal(t, "SIGNING_KEY_ALREADY_EXISTS", commonpb.FailureDetailsCode(lastAuditForKeyTest(t, sourceStore).GetFailure().GetDetails()))

	replay := apply(source, sourceStore, 5, rejectedProposal)
	var frozen *domain.ReplayedFailure
	require.True(t, errors.As(replay.Error, &frozen))
	require.Equal(t, "SIGNING_KEY_ALREADY_EXISTS", commonpb.FailureDetailsCode(frozen.FailureDetails()))
	require.True(t, replay.Replayed)
	require.False(t, replay.AuditEntryWritten)

	// Revocation makes the ID available again, with replacement material and
	// authority derived from the new parent in the same marked proposal.
	recreated := apply(source, sourceStore, 6, proposal(6,
		signingRevokeOrder("target", false),
		signingRegisterOrder("target", replacement, "root-b"),
	))
	require.NoError(t, recreated.Error)
	require.True(t, recreated.AuditEntryWritten)
	require.Equal(t, query.SigningKeyEntry{PublicKey: replacement, ParentKeyID: "root-b"}, readKeys(sourceStore)["target"])

	// Recovery rebuilds signing authority and the frozen failure from durable
	// state before the second checkpoint is exported.
	recovered := recoveredAuditKeyMachine(t, sourceStore)
	postRecoveryReplay := apply(recovered, sourceStore, 7, rejectedProposal)
	require.True(t, postRecoveryReplay.Replayed)
	require.True(t, errors.As(postRecoveryReplay.Error, &frozen))
	require.Equal(t, "SIGNING_KEY_ALREADY_EXISTS", commonpb.FailureDetailsCode(frozen.FailureDetails()))
	freshDuplicate := apply(recovered, sourceStore, 8, proposal(8,
		signingRegisterOrder("target", bad, "root-a"),
	))
	require.ErrorAs(t, freshDuplicate.Error, &duplicate, "recovered key store must still reject the ID")
	require.Equal(t, query.SigningKeyEntry{PublicKey: replacement, ParentKeyID: "root-b"}, readKeys(sourceStore)["target"])
	require.NoError(t, sourceStore.Flush())
	_, err = RunBackup(ctx, logging.Testing(), sourceStore, storage, "strict-signing", "second")
	require.NoError(t, err)
	manifest, err := ReadManifest(ctx, storage, ManifestKey("strict-signing"))
	require.NoError(t, err)
	restoredStore := restoreAuditKeyCheckpoint(t, storage, manifest)
	// Both the restore service and offline bootstrap run this production
	// preparation before activating the downloaded checkpoint. It discards
	// source-cluster state and reseeds the destination genesis boundary.
	require.NoError(t, attributes.PrepareForBackup(restoredStore))
	require.Equal(t, readKeys(sourceStore), readKeys(restoredStore))
	require.NotContains(t, readKeys(restoredStore), "staged")
	require.Equal(t, query.SigningKeyEntry{PublicKey: replacement, ParentKeyID: "root-b"}, readKeys(restoredStore)["target"])
	restored := recoveredAuditKeyMachine(t, restoredStore)
	restoredReplay := apply(restored, restoredStore, 9, rejectedProposal)
	require.True(t, restoredReplay.Replayed)
	require.False(t, restoredReplay.AuditEntryWritten)
	require.True(t, errors.As(restoredReplay.Error, &frozen))
	require.Equal(t, "SIGNING_KEY_ALREADY_EXISTS", commonpb.FailureDetailsCode(frozen.FailureDetails()))
	require.Equal(t, query.SigningKeyEntry{PublicKey: replacement, ParentKeyID: "root-b"}, readKeys(restoredStore)["target"])
	auditKeyCheckerClean(t, sourceStore)
	auditKeyCheckerClean(t, restoredStore)
}
