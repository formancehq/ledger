package admission

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"

	"github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestValidateProposalSize(t *testing.T) {
	t.Parallel()
	require.NoError(t, validateProposalSize(64, 64))
	var tooLarge *domain.ErrProposalTooLarge
	require.ErrorAs(t, validateProposalSize(65, 64), &tooLarge)
	require.Equal(t, 65, tooLarge.Size)
	require.Equal(t, 64, tooLarge.Limit)
	require.NoError(t, validateProposalSize(maxRaftProposalBytes, maxRaftProposalBytes))
	require.ErrorAs(t, validateProposalSize(maxRaftProposalBytes+1, maxRaftProposalBytes), &tooLarge)
	require.Equal(t, maxRaftProposalBytes, tooLarge.Limit)
}

func TestProposeAdmissionRejectsOversizeBeforeRaft(t *testing.T) {
	t.Parallel()

	admission, _ := createTestAdmission(t, createTestStore(t))
	proposer := NewMockProposer(gomock.NewController(t))
	// If the guard regresses, return a distinct error without printing the
	// oversized proposal as an unexpected mock argument.
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).
		Return(nil, errors.New("oversized command reached the Raft proposer")).AnyTimes()
	admission.proposer = proposer

	// Construct a prepared command with an oversized internal payload.
	// This exercises the admission guard independently of HTTP body limits.
	command := commands.NewCommand(&raftcmdpb.Order{
		Technical: &raftcmdpb.OrderTechnical{
			InputCheckpoints: [][]byte{make([]byte, maxRaftProposalBytes)},
		},
	})
	build, err := admission.builder.Build(plan.NewCoverage(), nil)
	require.NoError(t, err)

	future, cleanup, err := admission.proposeAdmission(t.Context(), command, build, maxRaftProposalBytes)
	var tooLarge *domain.ErrProposalTooLarge
	require.ErrorAs(t, err, &tooLarge)
	require.Equal(t, command.SizeVT(), tooLarge.Size)
	require.Equal(t, maxRaftProposalBytes, tooLarge.Limit)
	require.Nil(t, future)
	require.Nil(t, cleanup)
}

func TestRaftProposalBudgetIncludesEncodedAppendFraming(t *testing.T) {
	t.Parallel()
	// A payload at this size uses four-byte length prefixes, as does a
	// proposal at the limit. Use maximal Raft scalar values to bound the framing.
	const payloadSize = 1 << 21
	message := &raftpb.Message{
		Type: raftpb.MsgApp.Enum(), From: proto.Uint64(math.MaxUint64), To: proto.Uint64(math.MaxUint64),
		Term: proto.Uint64(math.MaxUint64), LogTerm: proto.Uint64(math.MaxUint64),
		Index: proto.Uint64(math.MaxUint64), Commit: proto.Uint64(math.MaxUint64),
		Entries: []*raftpb.Entry{{
			Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(math.MaxUint64), Index: proto.Uint64(math.MaxUint64),
			Data: make([]byte, payloadSize),
		}},
	}
	request := &rafttransportpb.SendMessageRequest{
		Message: &rafttransportpb.SendMessageRequest_Raft{Raft: &rafttransportpb.RaftRequestBatch{
			Messages: []*rafttransportpb.RaftRequestMessage{{
				Id: math.MaxUint64, Message: make([]byte, proto.Size(protoadapt.MessageV2Of(message))),
			}},
		}},
	}
	// Reserve another 16 bytes for the predicted index appended by the runner.
	framing := proto.Size(request) - payloadSize + 16
	require.LessOrEqual(t, maxRaftProposalBytes+framing, transport.GRPCMaxMsgSize)
}

func TestAdmitReplaysRetainedOutcomeAtProposalSizeLimit(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	request := metadataReplayRequest("at-limit", strings.Repeat("x", 4<<10))

	caller, err := auth.ResolveCallerAttribution(ctx)
	require.NoError(t, err)
	measure := func() (size, preloadedKeys int) {
		prepared, err := h.admission.prepareExecutionBatch(ctx, caller.Snapshot(), request)
		require.NoError(t, err)
		stopAfterMeasurement := errors.New("stop before submission")
		_, err = h.admission.builder.Run(ctx, prepared.command, prepared.build, func(cmd *raftcmdpb.Proposal) error {
			size = cmd.SizeVT()
			preloadedKeys = len(cmd.GetExecutionPlan().GetIdempotencyKeys())

			return stopAfterMeasurement
		}, h.admission.proposer)
		require.ErrorIs(t, err, stopAfterMeasurement)

		return size, preloadedKeys
	}

	// Set the budget to the first proposal's size so the initial request fits
	// exactly and the retained outcome makes the same request exceed the budget.
	limit, preloadedKeys := measure()
	require.Zero(t, preloadedKeys)
	original, err := h.admission.admitExecutionBatch(ctx, request, limit)
	require.NoError(t, err)
	require.False(t, original.Replayed)
	require.Len(t, original.Logs, 1)
	require.Len(t, h.proposals, 1)
	h.proposals[0].PredictedIndex = 0
	require.Equal(t, limit, h.proposals[0].SizeVT())

	// Rebuild the bridge from durable state before submitting a retry that must
	// fit without reloading the outcome from its execution plan.
	require.NoError(t, state.NewRecovery(h.machine, h.admission.store).RecoverState())
	audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
	size, preloadedKeys := measure()
	require.Equal(t, 1, preloadedKeys)
	require.Greater(t, size, limit, "the persisted outcome must push the retry over budget")
	replay, err := h.admission.admitExecutionBatch(ctx, request, limit)
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Len(t, replay.Logs, 1)
	require.True(t, proto.Equal(original.Logs[0], replay.Logs[0]), "replay must return the original committed log")
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, sequence, h.machine.State.NextSequenceID)
	require.Len(t, h.proposals, 2)
	require.Empty(t, h.proposals[1].GetExecutionPlan().GetIdempotencyKeys())
	h.proposals[1].PredictedIndex = 0
	require.LessOrEqual(t, h.proposals[1].SizeVT(), limit)
}

func TestAdmitReplaysRetainedOutcomeWithOversizedColdPreload(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const limit = 2048
	const scriptName = "payment"
	saved := &servicepb.Request{Type: &servicepb.Request_SaveNumscript{SaveNumscript: &servicepb.SaveNumscriptRequest{
		Ledger: "metadata-replay", Name: scriptName, Version: "1.0.0",
		Content: strings.Repeat(" ", 2*limit) + "send [USD/2 100] (source = @world destination = @alice)",
	}}}
	_, err := h.admission.Admit(ctx, &servicepb.ApplyRequest{Variant: &servicepb.ApplyRequest_Unsigned{
		Unsigned: &servicepb.ApplyBatch{Requests: []*servicepb.Request{saved}},
	}})
	require.NoError(t, err)

	request := metadataReplayRequest("cold-preload", "metadata")
	transaction := request.GetUnsigned().GetRequests()[0].GetApply().GetAction().GetCreateTransaction()
	transaction.Postings = nil
	transaction.ScriptReference = &servicepb.ScriptReference{Name: scriptName, Version: "1.0.0"}

	original, err := h.admission.admitExecutionBatch(ctx, request, limit)
	require.NoError(t, err)
	require.False(t, original.Replayed)
	require.Len(t, original.Logs, 1)
	require.Len(t, h.proposals, 2)
	require.NotEmpty(t, h.proposals[1].GetExecutionPlan().GetAttributes())
	require.LessOrEqual(t, h.proposals[1].SizeVT(), limit)

	// Discard the cache generations while keeping the committed store and
	// idempotency bridge intact, so the retry reloads the stored script.
	h.machine.Registry.Cache.Reset()
	audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
	caller, err := auth.ResolveCallerAttribution(ctx)
	require.NoError(t, err)
	prepared, err := h.admission.prepareExecutionBatch(ctx, caller.Snapshot(), request)
	require.NoError(t, err)
	prepared.build.ReleaseLoaders()
	prepared.command.ExecutionPlan.IdempotencyKeys = nil
	require.Greater(t, prepared.command.SizeVT(), limit, "cold attribute preloads alone must exceed the budget")

	replay, err := h.admission.admitExecutionBatch(ctx, request, limit)
	require.NoError(t, err)
	require.True(t, replay.Replayed)
	require.Len(t, replay.Logs, 1)
	require.True(t, proto.Equal(original.Logs[0], replay.Logs[0]))
	require.Len(t, h.proposals, 3)
	require.Nil(t, h.proposals[2].GetExecutionPlan())
	require.LessOrEqual(t, h.proposals[2].SizeVT(), limit)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, sequence, h.machine.State.NextSequenceID)

	// With the same cold inputs but no retained outcome, even a batch that
	// fits without its plan must have no business or audit effects.
	request.GetUnsigned().IdempotencyKey = "fresh-cold-preload"
	_, err = h.admission.admitExecutionBatch(ctx, request, limit)
	var tooLarge *domain.ErrProposalTooLarge
	require.ErrorAs(t, err, &tooLarge)
	require.Greater(t, tooLarge.Size, limit)
	require.Equal(t, limit, tooLarge.Limit)
	require.Len(t, h.proposals, 4)
	_, stored := h.machine.Registry.Idempotency.Get(request.GetUnsigned().GetIdempotencyKey())
	require.False(t, stored)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, sequence, h.machine.State.NextSequenceID)

	// A live key with changed business intent still records a conflict.
	request.GetUnsigned().IdempotencyKey = "cold-preload"
	transaction.Reference = "different"
	_, err = h.admission.admitExecutionBatch(ctx, request, limit)
	require.ErrorAs(t, err, new(*domain.ErrIdempotencyKeyConflict))
	require.Len(t, h.proposals, 5)
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
	require.Equal(t, sequence, h.machine.State.NextSequenceID)
}
