package node

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
)

func TestRetainedWALCatchUpFitsRaftTransport(t *testing.T) {
	t.Parallel()

	t.Run("default limit", func(t *testing.T) {
		testRetainedWALCatchUp(t, 0, []int{768 << 10, transport.GRPCMaxMsgSize - 1024})
	})
	t.Run("configured limit above transport ceiling", func(t *testing.T) {
		testRetainedWALCatchUp(t, 128<<20, []int{24 << 20, 24 << 20, 24 << 20})
	})
}

func testRetainedWALCatchUp(t *testing.T, configuredLimit uint64, payloadSizes []int) {
	t.Helper()

	const (
		leaderID  = uint64(1)
		learnerID = uint64(2)
	)

	setup := newTestApplierSetup(t)
	conf := &raftpb.ConfState{Voters: []uint64{leaderID}, Learners: []uint64{learnerID}}
	snapshot := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: new(uint64(1)), Term: new(uint64(1)), ConfState: conf,
	}}
	// Reuse a payload buffer to measure encoded message sizes without allocating
	// a second large buffer for framing. The WAL and RawNodes own immutable
	// entries and neither changes their bytes.
	payload := make([]byte, transport.GRPCMaxMsgSize)
	entries := []*raftpb.Entry{{Index: new(uint64(1)), Term: new(uint64(1))}}
	var expected []uint64
	for i, size := range payloadSizes {
		index := uint64(i) + 2
		entries = append(entries, &raftpb.Entry{
			Index: new(index), Term: new(uint64(1)), Data: payload[:size],
		})
		expected = append(expected, index)
	}
	lastRetained := expected[len(expected)-1]
	require.NoError(t, setup.wal.Append(
		&raftpb.HardState{Term: new(uint64(1)), Commit: new(lastRetained)}, entries,
	))
	require.NoError(t, setup.wal.CreateSnapshot(1, conf, nil))
	require.NoError(t, setup.wal.Compact(1))

	cfg := NodeConfig{NodeID: leaderID, MaxSizePerMsg: configuredLimit}
	cfg.SetDefaults()
	leader, err := raft.NewRawNode(&raft.Config{
		ID: leaderID, Storage: setup.wal, Applied: lastRetained, ElectionTick: cfg.ElectionTick,
		HeartbeatTick: cfg.HeartbeatTick, MaxSizePerMsg: cfg.raftAppendEntriesLimit(),
		MaxInflightMsgs: cfg.MaxInflightMsgs, Logger: NewLoggerAdapter(logging.Testing()),
	})
	require.NoError(t, err)
	learnerStorage := raft.NewMemoryStorage()
	require.NoError(t, learnerStorage.ApplySnapshot(snapshot))
	require.NoError(t, learnerStorage.SetHardState(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}))
	learner, err := raft.NewRawNode(&raft.Config{
		ID: learnerID, Storage: learnerStorage, Applied: 1, ElectionTick: cfg.ElectionTick,
		HeartbeatTick: cfg.HeartbeatTick, MaxSizePerMsg: cfg.MaxSizePerMsg,
		MaxInflightMsgs: cfg.MaxInflightMsgs, Logger: NewLoggerAdapter(logging.Testing()),
	})
	require.NoError(t, err)

	require.NoError(t, leader.Campaign())
	var catchUpIndexes []uint64
	// Deliver real Raft messages between the voter and learner. Apply Ready
	// synchronously so the test needs neither timers nor network scheduling.
	for range 10 {
		if leader.HasReady() {
			rd := leader.Ready()
			require.NoError(t, setup.wal.Append(rd.HardState, rd.Entries))
			leader.Advance(rd)
			for _, msg := range rd.Messages {
				if msg.GetType() == raftpb.MsgApp && msg.GetTo() == learnerID {
					msgSize := proto.Size(msg)
					require.LessOrEqual(t, msgSize, transport.GRPCMaxMsgSize, "Raft append alone exceeds the transport limit")

					// Only the byte length matters to the request's encoded size.
					message := &rafttransportpb.RaftRequestMessage{
						Id: math.MaxUint64, Message: payload[:msgSize],
					}
					require.LessOrEqual(t, raftRequestWireSize(raftRequestMessageWireSize(message)), transport.GRPCMaxMsgSize,
						"the full Raft transport request must fit")
					for _, entry := range msg.GetEntries() {
						if entry.GetIndex() <= lastRetained {
							catchUpIndexes = append(catchUpIndexes, entry.GetIndex())
						}
					}
				}
				require.NoError(t, learner.Step(msg))
			}
		}

		if learner.HasReady() {
			rd := learner.Ready()
			require.NoError(t, learnerStorage.Append(rd.Entries))
			if !raft.IsEmptyHardState(rd.HardState) {
				require.NoError(t, learnerStorage.SetHardState(rd.HardState))
			}
			learner.Advance(rd)
			for _, msg := range rd.Messages {
				require.NoError(t, leader.Step(msg))
			}
		}

		if learner.Status().GetCommit() == lastRetained+1 {
			break
		}
	}
	require.Equal(t, expected, catchUpIndexes, "learner must receive each retained entry in order")
	require.Equal(t, lastRetained+1, learner.Status().GetCommit(), "learner must advance through the leader's no-op")
}
