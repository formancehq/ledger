package state

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func TestPayloadMirrorStatusCommitsOnlyWithIngestion(t *testing.T) {
	t.Parallel()
	for _, mode := range []commonpb.LedgerMode{commonpb.LedgerMode_LEDGER_MODE_MIRROR, commonpb.LedgerMode_LEDGER_MODE_NORMAL} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()
			machine, store, _ := newTestMachine(t)
			create := createLedgerOrder("mirror")
			create.GetLedgerScoped().GetCreateLedger().Mode = mode
			result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, create)))
			require.NoError(t, err)
			require.NoError(t, result.Results[0].Error)
			ingest := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "mirror", Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: &raftcmdpb.MirrorLogEntry{
					V2LogId: 1, Data: &raftcmdpb.MirrorLogEntry_FillGap{FillGap: &raftcmdpb.MirrorFillGap{}},
				}}},
			}}}
			p := makeProposal(2, ingest)
			p.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{Kind: &raftcmdpb.TechnicalUpdate_MirrorSync{MirrorSync: &raftcmdpb.MirrorSyncUpdate{LedgerName: "mirror", SourceLogCount: 12, ClearError: true}}}}
			result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, p))
			require.NoError(t, err)
			reader, err := store.NewDirectReadHandle()
			require.NoError(t, err)
			defer func() { require.NoError(t, reader.Close()) }()
			head, err := query.ReadMirrorSourceHead(reader, "mirror")
			require.NoError(t, err)
			if mode == commonpb.LedgerMode_LEDGER_MODE_MIRROR {
				require.NoError(t, result.Results[0].Error)
				require.Equal(t, uint64(12), head)
			} else {
				var rejected *domain.ErrLedgerNotInMirrorMode
				require.ErrorAs(t, result.Results[0].Error, &rejected)
				require.Zero(t, head, "business rejection must discard technical status")
			}
		})
	}
}

func TestPayloadHistoryAuditsAppliedPolicyAndRecovers(t *testing.T) {
	t.Parallel()

	modern, newStore, _ := newTestMachine(t)
	policy := idempotencyTestPolicy(2, 10000)
	steps := []*raftcmdpb.Proposal{
		clusterPolicyProposal(1, policy),
		makeProposal(2, createLedgerOrder("payload")),
		clusterPolicyProposal(3, policy.CloneVT()),
		clusterPolicyProposal(4, idempotencyTestPolicy(2, 20000)),
		clusterPolicyProposal(5, idempotencyTestPolicy(1, 10000)),
		clusterPolicyProposal(6, nil),
		makeProposal(7, createLedgerOrder("payload")), // Audited business failure.
	}
	for i, p := range steps {
		index := uint64(i + 1)
		wire := p.CloneVT()
		entry := makeEntry(t, index, wire)
		before := wire.CloneVT()
		prepared, err := modern.PrepareDecodedEntries(t.Context(), newStore, DecodedEntry{Entry: entry, Proposal: wire})
		require.NoError(t, err)
		require.True(t, proto.Equal(before, wire), "apply must not mutate the wire proposal")
		require.NoError(t, modern.CommitPreparedBatch(t.Context(), prepared))
		fresh := prepared.Result
		nativePolicy := wire.GetSetClusterPolicy() != nil
		// Only the higher revision is audited; no-ops and rejections are not.
		require.Equal(t, !nativePolicy || i == 0, fresh.Results[0].AuditEntryWritten)
		switch i {
		case 3:
			require.ErrorAs(t, fresh.Results[0].Error, new(*domain.ErrClusterPolicyRevisionConflict))
		case 4:
			require.ErrorAs(t, fresh.Results[0].Error, new(*domain.ErrStaleClusterPolicy))
		case 5:
			require.ErrorAs(t, fresh.Results[0].Error, new(*domain.ErrClusterPolicyInvalid))
		case 6:
			require.ErrorAs(t, fresh.Results[0].Error, new(*domain.ErrLedgerAlreadyExists))
		default:
			require.NoError(t, fresh.Results[0].Error)
		}
		if nativePolicy {
			require.Empty(t, fresh.Results[0].Logs)
		}
	}
	require.Equal(t, uint64(4), modern.State.NextAuditSequenceID, "the applied policy, business success and failure are audited")
	require.Equal(t, uint64(2), modern.State.NextSequenceID, "only ledger creation consumes a log sequence")

	reader, err := newStore.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	audited, err := query.ReadAuditEntry(t.Context(), reader, 1)
	require.NoError(t, err)
	require.NotNil(t, audited.GetClusterPolicy())
	require.Zero(t, audited.GetOrderCount())
	require.Empty(t, audited.GetLedgers())
	decoded := &commonpb.ClusterPolicy{}
	require.NoError(t, decoded.UnmarshalVT(audited.GetClusterPolicy().GetSerializedPolicy()))
	require.True(t, proto.Equal(policy, decoded))
	business, err := query.ReadAuditEntry(t.Context(), reader, 2)
	require.NoError(t, err)
	require.Greater(t, business.GetTimestamp().GetData(), audited.GetTimestamp().GetData())

	recovered := recoverMachineOnStore(t, newStore)
	require.True(t, proto.Equal(modern.State.ClusterPolicy, recovered.State.ClusterPolicy))
	require.Equal(t, modern.State.LastAppliedIndex, recovered.State.LastAppliedIndex)
	require.Equal(t, modern.State.LastAppliedTimestamp, recovered.State.LastAppliedTimestamp)
	require.Equal(t, modern.State.NextAuditSequenceID, recovered.State.NextAuditSequenceID)
	require.Equal(t, modern.State.LastAuditHash, recovered.State.LastAuditHash)
}

func TestPolicyPayloadMaintenanceAndAuditGuards(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	machine.sharedState.SetMaintenanceMode(true)
	p := clusterPolicyProposal(1, idempotencyTestPolicy(2, 100))
	beforeTime := machine.State.LastAppliedTimestamp
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, p))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.True(t, result.Results[0].AuditEntryWritten, "maintenance mode does not block policy changes")
	require.Equal(t, uint64(2), machine.State.ClusterPolicy.GetRevision())
	require.Greater(t, machine.State.LastAppliedTimestamp, beforeTime)
	require.True(t, machine.sharedState.MaintenanceMode())
	machine.sharedState.SetMaintenanceMode(false)

	// A policy that cannot be audited stops apply before any state changes.
	machine.State.NextAuditSequenceID = ^uint64(0)
	_, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, clusterPolicyProposal(2, idempotencyTestPolicy(3, 100))))
	require.ErrorAs(t, err, new(*domain.ErrSequenceExhausted))
	require.Equal(t, uint64(2), machine.State.ClusterPolicy.GetRevision())

	unkeyed, unkeyedStore, _ := newTestMachine(t)
	unkeyed.State.AuditKey = ""
	revision := unkeyed.State.ClusterPolicy.GetRevision()
	_, err = unkeyed.ApplyEntries(t.Context(), unkeyedStore, makeEntry(t, 1, clusterPolicyProposal(1, idempotencyTestPolicy(revision+1, 100))))
	require.ErrorContains(t, err, "audit key is not committed")
	require.Equal(t, revision, unkeyed.State.ClusterPolicy.GetRevision())
}

func TestTechnicalPayloadBeforeAuditKeyAndWithoutAudit(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	machine.State.AuditKey = ""
	p := makeProposal(1)
	p.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{Kind: &raftcmdpb.TechnicalUpdate_AuditKey{AuditKey: []byte("0123456789abcdef0123456789abcdef")}}}
	beforeTime := machine.State.LastAppliedTimestamp
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, p))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.False(t, result.Results[0].AuditEntryWritten)
	require.NotEmpty(t, machine.State.AuditKey)
	require.Equal(t, beforeTime, machine.State.LastAppliedTimestamp)
	require.Equal(t, uint64(1), machine.State.NextAuditSequenceID)
	// A technical write after initialization still cannot enter the audit path.
	p = makeProposal(2)
	p.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{Kind: &raftcmdpb.TechnicalUpdate_EventsSink{EventsSink: &raftcmdpb.EventsSinkUpdate{SinkName: "sink", Cursor: 17}}}}
	result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, p))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.False(t, result.Results[0].AuditEntryWritten)
	require.Equal(t, beforeTime, machine.State.LastAppliedTimestamp)
}

func TestPayloadBatchIdempotency(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	apply := func(index uint64, ledger string) ApplyResult {
		p := makeProposal(index, createLedgerOrder(ledger))
		p.Idempotency = &commonpb.Idempotency{Key: "payload-key"}
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, index, p))
		require.NoError(t, err)

		return result.Results[0]
	}
	first := apply(1, "first")
	require.NoError(t, first.Error)
	replay := apply(2, "first")
	require.NoError(t, replay.Error)
	require.True(t, replay.Replayed)
	require.False(t, replay.AuditEntryWritten)
	conflict := apply(3, "different")
	require.Error(t, conflict.Error)
	require.False(t, conflict.Replayed, "different native batches must not hash as an empty order list")
	require.True(t, conflict.AuditEntryWritten)
}
