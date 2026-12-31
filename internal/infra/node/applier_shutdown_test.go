package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/spool"
)

// pausingSpool holds ReplayUntil once pauseAfter has been applied, and fails
// appends of failAppendAt when it is set.
type pausingSpool struct {
	spool.Spool

	pauseAfter   uint64
	paused       chan struct{}
	resume       chan struct{}
	failAppendAt uint64
	appendErr    error
}

func (s *pausingSpool) AppendCommittedEntries(ctx context.Context, entries ...*raftpb.Entry) error {
	for _, entry := range entries {
		if s.failAppendAt != 0 && entry.GetIndex() == s.failAppendAt {
			return s.appendErr
		}
	}

	return s.Spool.AppendCommittedEntries(ctx, entries...)
}

func (s *pausingSpool) ReplayUntil(ctx context.Context, end spool.Position, lastApplied uint64, applyFn func(*raftpb.Entry) error) error {
	return s.Spool.ReplayUntil(ctx, end, lastApplied, func(entry *raftpb.Entry) error {
		if err := applyFn(entry); err != nil {
			return err
		}
		if entry.GetIndex() == s.pauseAfter {
			close(s.paused)
			<-s.resume
		}

		return nil
	})
}

// TestApplierRunJoinsReplayBeforeReturning makes Run exit from its spool branch
// while a maintenance task is replaying the spool. Node shutdown closes the
// store as soon as Run returns, so the replay must have exited by then.
// Restarting on the same directories must recover the entries it left behind.
func TestApplierRunJoinsReplayBeforeReturning(t *testing.T) {
	t.Parallel()

	appendErr := errors.New("spool append failed")

	for _, tc := range []struct {
		name         string
		failAppendAt uint64
		wantErr      error
	}{
		{name: "stopped during response handoff"},
		{name: "spool append failure", failAppendAt: 4, wantErr: appendErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				ctx := logging.TestingContext()
				dir := t.TempDir()
				setup, closeSetup := newSentinelApplier(t, dir, false)
				replaySpool := &pausingSpool{
					Spool:        setup.spool,
					pauseAfter:   2,
					paused:       make(chan struct{}),
					resume:       make(chan struct{}),
					failAppendAt: tc.failAppendAt,
					appendErr:    appendErr,
				}
				setup.applier.spool = replaySpool
				setup.applier.replayBatchSize = 1
				// Nobody receives from the sink, so only stop can end a handoff.
				setup.applier.responseSink = make(LocalResponses)

				// The checkpoint gates the applier. Entries 2 and 3 are spooled
				// behind it and replayed by the maintenance task.
				checkpoint, _ := makeCreateQueryCheckpointEntry(t, 1)
				second, _ := makeCreateLedgerEntry(t, 2, "replayed-before-exit")
				third, _ := makeCreateLedgerEntry(t, 3, "pending-in-replay")
				fourth, _ := makeCreateLedgerEntry(t, 4, "received-while-gated")
				require.NoError(t, setup.wal.Append(&raftpb.HardState{
					Term: proto.Uint64(1), Vote: proto.Uint64(1), Commit: proto.Uint64(4),
				}, []*raftpb.Entry{checkpoint, second, third, fourth}))

				var runErr error
				shutdown := make(chan struct{})
				go func() {
					defer close(shutdown)
					runErr = setup.applier.Run(ctx, setup.stop)
					closeSetup()
				}()

				setup.applier.Submit([]*raftpb.Entry{checkpoint, second, third}, setup.confState, nil, setup.stop)
				<-replaySpool.paused
				setup.applier.Submit([]*raftpb.Entry{fourth}, setup.confState, []*raftpb.Message{makeApplyResp(1, 4)}, setup.stop)
				synctest.Wait()

				if tc.wantErr == nil {
					close(setup.stop)
					synctest.Wait()
				}
				close(replaySpool.resume)
				<-shutdown
				synctest.Wait()

				require.ErrorIs(t, runErr, tc.wantErr)
				require.Equal(t, uint64(2), setup.fsm.LastPersistedIndex(), "the replay must stop at the next entry")

				restarted, _ := newSentinelApplier(t, dir, false)
				upToDate, err := restarted.applier.RecoverAndReplay(ctx)
				require.NoError(t, err)
				require.True(t, upToDate)
				appliedIndex, err := query.ReadLastAppliedIndex(restarted.store)
				require.NoError(t, err)
				require.Equal(t, uint64(4), appliedIndex)
				for _, name := range []string{"replayed-before-exit", "pending-in-replay", "received-while-gated"} {
					require.True(t, listLedgerContains(restarted.store, name), name)
				}
			})
		})
	}
}
