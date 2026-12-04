package auditreplay

import (
	"errors"
	"fmt"
	"iter"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func registerSigningOrder(id, parent string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{
			KeyId: id, ParentKeyId: parent, PublicKey: make([]byte, 32),
		}},
	}}}
}

func cascadeSigningOrder(id string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_RevokeSigningKey{RevokeSigningKey: &raftcmdpb.RevokeSigningKeyOrder{KeyId: id, Cascade: true}},
	}}}
}

func TestSigningScratchIndexPreservesProposalOrderAndCommittedEdges(t *testing.T) {
	t.Parallel()

	replayer, err := New(t.Context(), logging.Testing(), "test", DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })
	register, revoke := registerSigningOrder, cascadeSigningOrder
	ts := &commonpb.Timestamp{Data: 1}
	const children = 512
	want := make([]string, children, children+2)
	for i := children - 1; i >= 0; i-- {
		want[i] = fmt.Sprintf("key-%03d", i)
		_, err := replayer.Replay(ts, []*raftcmdpb.Order{register(want[i], "root")})
		require.NoError(t, err)
	}

	// Committed identity must be visible after the proposal overlay resets.
	_, err = replayer.Replay(ts, []*raftcmdpb.Order{register(want[0], "")}, uint32(capabilities.StrictSigningKeyCreate))
	var duplicate *domain.ErrSigningKeyAlreadyExists
	require.ErrorAs(t, err, &duplicate)

	// A historical proposal can reparent a key more than once. Only the
	// last edge may cross the commit boundary.
	_, err = replayer.Replay(ts, []*raftcmdpb.Order{register(want[0], "other"), register(want[0], "new-parent")})
	require.NoError(t, err)
	// A completed traversal is still unpublished if a later order fails.
	_, err = replayer.Replay(ts, []*raftcmdpb.Order{revoke("root"), register("", "")})
	require.Error(t, err)

	logs, err := replayer.Replay(ts, []*raftcmdpb.Order{register("pending-z", "root"), register("pending-a", "root"), revoke("root")})
	require.NoError(t, err)
	require.Len(t, logs, 3)
	require.Empty(t, logs[2].GetPayload().GetRevokeSigningKey().GetCascadedKeyIds())
	rootCascade := logs[2].GetSequence()
	ordinaryRegistration := logs[1].GetSequence()

	logs, err = replayer.Replay(ts, []*raftcmdpb.Order{revoke("other"), revoke("new-parent"), revoke("root")})
	require.NoError(t, err)
	require.Len(t, logs, 3)
	other, moved, rootAgain := logs[0].GetSequence(), logs[1].GetSequence(), logs[2].GetSequence()

	// The committed cascade cleared both membership and the incoming edge.
	_, err = replayer.Replay(ts, []*raftcmdpb.Order{register(want[0], "")}, uint32(capabilities.StrictSigningKeyCreate))
	require.NoError(t, err)

	result, err := replayer.Finish(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, result.Close()) }()
	read := func(seq uint64, expected []string) {
		t.Helper()
		var got []string
		split, err := result.VisitSigningCascade(t.Context(), seq, func(id string) { got = append(got, id) })
		require.NoError(t, err)
		require.True(t, split)
		require.Equal(t, expected, got)
	}
	read(rootCascade, append(want[1:], "pending-z", "pending-a"))
	read(other, nil)
	read(moved, want[:1])
	read(rootAgain, nil)
	split, err := result.VisitSigningCascade(t.Context(), ordinaryRegistration, func(string) { t.Fatal("registration has no descendants") })
	require.NoError(t, err)
	require.False(t, split)
}

func TestSigningJournalKeepsFirstTouchAcrossCascades(t *testing.T) {
	t.Parallel()

	replayer, err := New(t.Context(), logging.Testing(), "test", DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })
	register, revoke := registerSigningOrder, cascadeSigningOrder
	ts := &commonpb.Timestamp{Data: 1}
	// Historical registrations can form cycles. The root must not reappear
	// as a descendant when the traversal reaches it again through "a".
	_, err = replayer.Replay(ts, []*raftcmdpb.Order{register("z", "root"), register("a", "z"), register("root", "a")})
	require.NoError(t, err)
	logs, err := replayer.Replay(ts, []*raftcmdpb.Order{
		revoke("root"), register("a", "new"), register("z", "new"), revoke("new"),
	}, uint32(capabilities.StrictSigningKeyCreate))
	require.NoError(t, err)
	require.Len(t, logs, 4)
	first, second := logs[0].GetSequence(), logs[3].GetSequence()

	result, err := replayer.Finish(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, result.Close()) }()
	for _, seq := range []uint64{first, second} {
		var got []string
		split, err := result.VisitSigningCascade(t.Context(), seq, func(id string) { got = append(got, id) })
		require.NoError(t, err)
		require.True(t, split)
		require.Equal(t, []string{"z", "a"}, got, "log %d", seq)
	}
}

type failSecondSigningBatch struct {
	*signingIndex

	failure error
	armed   bool
	calls   int
}

func (s *failSecondSigningBatch) Stage(batch *dal.WriteSession, updates iter.Seq[state.AuditReplaySigningUpdate]) error {
	if s.armed {
		s.calls++
		if s.calls == 2 {
			return s.failure
		}
	}

	return s.signingIndex.Stage(batch, updates)
}

func TestSigningJournalHidesReplayAfterPartialCommit(t *testing.T) {
	t.Parallel()

	logger := logging.Testing()
	meter := noop.NewMeterProvider().Meter("test")
	config := DefaultConfig()
	scratch, err := newScratchStore(t.TempDir(), logger, meter, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, scratch.Close()) })
	c, err := cache.New(config.RotationInterval, meter)
	require.NoError(t, err)
	setup := scratchSetup(pebbleReplayFixture{scratch}, config)
	index := &failSecondSigningBatch{
		signingIndex: &signingIndex{scratch: pebbleReplayFixture{scratch}},
		failure:      errors.New("second signing batch failed"),
	}
	setup.SigningIndex = index
	replayer, err := state.NewAuditReplayer(logger, "test", scratch, c, setup, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	ts := &commonpb.Timestamp{Data: 1}
	const children = 512
	for i := range children {
		_, err := replayer.Replay(ts, []*raftcmdpb.Order{registerSigningOrder(fmt.Sprintf("child-%03d", i), "root")})
		require.NoError(t, err)
	}
	index.armed = true
	logs, err := replayer.Replay(ts, []*raftcmdpb.Order{cascadeSigningOrder("root")})
	require.ErrorIs(t, err, index.failure)
	require.Empty(t, logs)
	require.Equal(t, 2, index.calls)
	// The first batch changed the underlying scratch graph. The public
	// replay API must still refuse to expose or resume that partial state.
	deleted, err := index.HasKey("child-254")
	require.NoError(t, err)
	require.False(t, deleted)
	retained, err := index.HasKey("child-255")
	require.NoError(t, err)
	require.True(t, retained)
	reader, err := scratch.NewDirectReadHandle()
	require.NoError(t, err)
	keys, malformed, err := query.ReadSigningKeys(reader)
	require.NoError(t, reader.Close())
	require.NoError(t, err)
	require.Empty(t, malformed)
	require.NotContains(t, keys, "child-254")
	require.Contains(t, keys, "child-255")
	result, err := replayer.Finish(t.Context())
	require.ErrorIs(t, err, index.failure)
	require.Nil(t, result)
	_, err = replayer.Replay(ts, []*raftcmdpb.Order{cascadeSigningOrder("root")})
	require.ErrorIs(t, err, index.failure)
	require.Equal(t, 2, index.calls)
}
