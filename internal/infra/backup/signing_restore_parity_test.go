package backup

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// The second algorithm is deliberately not admissible yet. Applying its orders
// directly exercises the future row format and its audit history after restore.
func TestBackup_VersionedSigningKeyCheckpointParity(t *testing.T) {
	t.Parallel()
	const bucketID = "versioned-signing-key"
	ctx := t.Context()
	storage := newInMemoryBackupStorage()
	machine, source, _ := newCreationTestMachine(t)
	firstKey := bytes.Repeat([]byte{0xa5}, 2048)
	replacementKey := bytes.Repeat([]byte{0x5a}, 2048)
	register := func(publicKey []byte) *raftcmdpb.Order {
		order := signingRegisterOrder("future", publicKey, "")
		order.GetSystemScoped().GetRegisterSigningKey().Algorithm = signaturepb.Algorithm(1)

		return order
	}
	readKeys := func(store *dal.Store) map[string]query.SigningKeyEntry {
		t.Helper()
		handle, err := store.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { require.NoError(t, handle.Close()) }()
		keys, malformed, err := query.ReadSigningKeys(handle)
		require.NoError(t, err)
		require.Empty(t, malformed)

		return keys
	}

	applySigningEntry(t, machine, source, 1, register(firstKey))
	require.NoError(t, source.Flush())
	first, err := RunBackup(ctx, logging.Testing(), source, storage, bucketID, "full")
	require.NoError(t, err)
	require.Equal(t, query.SigningKeyEntry{Algorithm: signaturepb.Algorithm(1), PublicKey: firstKey}, readKeys(source)["future"])

	applySigningEntry(t, machine, source, 2, signingRevokeOrder("future", false), register(replacementKey))
	require.NoError(t, source.Flush())
	second, err := RunBackup(ctx, logging.Testing(), source, storage, bucketID, "second")
	require.NoError(t, err)
	require.Greater(t, second.LastLogSequence, first.LastLogSequence)
	manifest, err := ReadManifest(ctx, storage, ManifestKey(bucketID))
	require.NoError(t, err)
	restored := restoreAuditKeyCheckpoint(t, storage, manifest)
	require.NoError(t, attributes.PrepareForBackup(restored))
	require.Equal(t, readKeys(source), readKeys(restored))
	require.Equal(t, query.SigningKeyEntry{Algorithm: signaturepb.Algorithm(1), PublicKey: replacementKey}, readKeys(restored)["future"])
	auditKeyCheckerClean(t, restored)
}

func TestBackup_UncommittedRejectionKeepsHLCParityAfterSecondCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	storage := newInMemoryBackupStorage()
	source, sourceStore, _ := newCreationTestMachine(t)
	applySigningEntry(t, source, sourceStore, 1, signingRegisterOrder("before", make([]byte, 32), ""))
	require.NoError(t, sourceStore.Flush())
	_, err := RunBackup(ctx, logging.Testing(), sourceStore, storage, "hlc-parity", "full")
	require.NoError(t, err)

	// The second checkpoint supplies the restored HLC. A later
	// uncommitted rejection must leave that clock unchanged on the source.
	applySigningEntry(t, source, sourceStore, 2, signingRegisterOrder("after", make([]byte, 32), ""))
	auditedTimestamp := source.State.LastAppliedTimestamp
	key := "retry-after-uncommitted"
	newProposal := func(id uint64, preloadUnavailable bool) *raftcmdpb.Proposal {
		order := signingRegisterOrder("retry", make([]byte, 32), "")
		if preloadUnavailable {
			order.Technical = &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE}}
		}

		return &raftcmdpb.Proposal{
			Id: id, Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{order}}},
			Date:           &commonpb.Timestamp{Data: auditedTimestamp + 1_000_000},
			Idempotency:    &commonpb.Idempotency{Key: key},
			ExecutionPlan:  &raftcmdpb.ExecutionPlan{},
			CallerSnapshot: commands.SystemCallerSnapshot(commands.ComponentClusterConfig),
		}
	}
	apply := func(machine *state.Machine, store *dal.Store, index uint64, proposal *raftcmdpb.Proposal) state.ApplyResult {
		data, marshalErr := proto.Marshal(proposal)
		require.NoError(t, marshalErr)
		result, applyErr := machine.ApplyEntries(ctx, store, &raftpb.Entry{
			Index: new(index), Term: proto.Uint64(1), Type: new(raftpb.EntryNormal), Data: data,
		})
		require.NoError(t, applyErr)
		require.Len(t, result.Results, 1)

		return result.Results[0]
	}

	rejected := apply(source, sourceStore, 3, newProposal(3, true))
	require.ErrorIs(t, rejected.Error, domain.ErrPreloadUnavailable)
	require.False(t, rejected.AuditEntryWritten)
	require.Equal(t, auditedTimestamp, source.State.LastAppliedTimestamp)
	require.NoError(t, sourceStore.Flush())
	second, err := RunBackup(ctx, logging.Testing(), sourceStore, storage, "hlc-parity", "second")
	require.NoError(t, err)
	require.Positive(t, second.LastAuditSequence)
	manifest, err := ReadManifest(ctx, storage, ManifestKey("hlc-parity"))
	require.NoError(t, err)
	restoredStore := restoreAuditKeyCheckpoint(t, storage, manifest)
	sourceTimestamp, err := query.ReadLastAppliedTimestamp(sourceStore)
	require.NoError(t, err)
	restoredTimestamp, err := query.ReadLastAppliedTimestamp(restoredStore)
	require.NoError(t, err)
	require.Equal(t, auditedTimestamp, sourceTimestamp)
	require.Equal(t, sourceTimestamp, restoredTimestamp)

	// The same keyed request must execute on both stores; the rejected attempt
	// left no frozen outcome, and both clocks issue the same effective date.
	restored := recoveredAuditKeyMachine(t, restoredStore)
	for _, pair := range []struct {
		machine *state.Machine
		store   *dal.Store
	}{{source, sourceStore}, {restored, restoredStore}} {
		index := pair.machine.State.LastAppliedIndex + 1
		result := apply(pair.machine, pair.store, index, newProposal(index, false))
		require.NoError(t, result.Error)
		require.False(t, result.Replayed)
		require.True(t, result.AuditEntryWritten)
		require.Equal(t, auditedTimestamp+1_000_000, pair.machine.State.LastAppliedTimestamp)
	}
}

func signingRevokeOrder(keyID string, cascade bool) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_SystemScoped{
			SystemScoped: &raftcmdpb.SystemScopedOrder{
				Payload: &raftcmdpb.SystemScopedOrder_RevokeSigningKey{
					RevokeSigningKey: &raftcmdpb.RevokeSigningKeyOrder{
						KeyId:   keyID,
						Cascade: cascade,
					},
				},
			},
		},
	}
}

func signingKeyIDs(t *testing.T, store *dal.Store) []string {
	t.Helper()

	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)

	defer func() { _ = handle.Close() }()

	rows, malformed, err := query.ReadSigningKeys(handle)
	require.NoError(t, err)
	require.Empty(t, malformed)

	ids := make([]string, 0, len(rows))
	for keyID := range rows {
		ids = append(ids, keyID)
	}

	return ids
}

// TestBackup_SigningCascadeSecondCheckpointParity is the cross-lifecycle proof
// (invariant #11) for the EN-2011 cascade.
//
// The batch is applied by the real FSM after a first checkpoint. The second
// checkpoint carries the cascade outcome and is compared with the live source
// before the checker verifies its audit history.
//
// The checkpoint is what makes it sharp. It carries C's row verbatim, because C
// was live when the first backup ran. The second checkpoint must remove it;
// a missed cascade would leave a usable credential on the restored cluster.
func TestBackup_SigningCascadeSecondCheckpointParity(t *testing.T) {
	t.Parallel()

	const bucketID = "bucket"

	var (
		parentPub      = bytes.Repeat([]byte{0x11}, 32)
		childPub       = bytes.Repeat([]byte{0x22}, 32)
		replacementPub = bytes.Repeat([]byte{0x33}, 32)
		survivorPub    = bytes.Repeat([]byte{0x44}, 32)
	)

	ctx := context.Background()
	storage := newInMemoryBackupStorage()

	src, srcStore, _ := newCreationTestMachine(t)

	// Pre-checkpoint: P with child C, plus an unrelated root the cascade must
	// leave alone, so the checkpoint is non-trivial and the comparison has a
	// positive case as well as a negative one.
	applySigningEntry(t, src, srcStore, 1, signingRegisterOrder("P", parentPub, ""))
	applySigningEntry(t, src, srcStore, 2, signingRegisterOrder("C", childPub, "P"))
	applySigningEntry(t, src, srcStore, 3, signingRegisterOrder("survivor", survivorPub, ""))
	require.NoError(t, srcStore.Flush())

	full, err := RunBackup(ctx, logging.Testing(), srcStore, storage, bucketID, "bk-full")
	require.NoError(t, err)
	require.Positive(t, full.LastLogSequence)

	require.ElementsMatch(t, []string{"P", "C", "survivor"}, signingKeyIDs(t, srcStore),
		"the checkpoint is taken while C is live, so it carries C's row")

	// After the checkpoint: the reported sequence, in one proposal.
	applySigningEntry(t, src, srcStore, 4,
		signingRevokeOrder("C", false),
		signingRegisterOrder("C", replacementPub, "P"),
		signingRevokeOrder("P", true),
	)
	require.NoError(t, srcStore.Flush())

	require.ElementsMatch(t, []string{"survivor"}, signingKeyIDs(t, srcStore),
		"live apply must leave only the unrelated root")

	second, err := RunBackup(ctx, logging.Testing(), srcStore, storage, bucketID, "second")
	require.NoError(t, err)
	require.Greater(t, second.LastLogSequence, full.LastLogSequence)

	manifest, err := ReadManifest(ctx, storage, ManifestKey(bucketID))
	require.NoError(t, err)

	// Restore the second complete checkpoint.
	dstStore := restoreAuditKeyCheckpoint(t, storage, manifest)
	require.ElementsMatch(t, signingKeyIDs(t, srcStore), signingKeyIDs(t, dstStore))
	require.NotContains(t, signingKeyIDs(t, dstStore), "C")

	// The checker re-derives the cascade from the audit chain and compares it to
	// the restored rows, so agreement here is the audit side of the same claim.
	var findings []*servicepb.CheckStoreError

	checker := check.NewChecker(dstStore, attributes.New(), logging.Testing())
	require.NoError(t, checker.Check(ctx, func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			findings = append(findings, e.Error)
		}
	}))

	require.Empty(t, findings, "the restored store must carry no integrity findings")
}
