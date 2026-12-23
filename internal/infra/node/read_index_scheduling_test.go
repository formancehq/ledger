package node

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestOrchestrateReadIndexScheduling(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		id        uint64
		proposal  bool
		wantMsg   raftpb.MessageType
		wantDelay time.Duration
	}{
		{name: "idle leader", id: 1, wantMsg: raftpb.MsgHeartbeat},
		{name: "idle follower", id: 2, wantMsg: raftpb.MsgReadIndex},
		{name: "leader with pending proposal", id: 1, proposal: true, wantMsg: raftpb.MsgHeartbeat, wantDelay: 10 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				setup := newTestApplierSetup(t)
				h := newReadIndexRestartHarness(t)
				require.NoError(t, h.nodes[1].Campaign())
				h.drain(nil)
				raw := h.nodes[tt.id]
				require.False(t, raw.HasReady())
				n := &Node{
					rawNode:          raw,
					transport:        newForceRemoveTransport(t),
					applier:          setup.applier,
					logger:           logging.Testing(),
					readies:          make(chan raft.Ready, 1),
					proposeCh:        make(chan *Proposal),
					clusterCommandCh: make(chan *clusterCommand),
					pendingReads:     &SyncMap[string, *readIndexRequest]{},
				}
				stop := make(chan struct{})
				stopped := make(chan error, 1)
				go func() { stopped <- n.orchestrate(t.Context(), stop) }()
				defer func() {
					close(stop)
					require.NoError(t, <-stopped)
				}()
				synctest.Wait()

				proposalData := []byte("pending write")
				if tt.proposal {
					p := newProposal(1, proposalData, nil)
					n.proposeCh <- p
					_, err := p.Wait(t.Context())
					require.NoError(t, err)
				}

				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				readErr := make(chan error, 1)
				start := time.Now()
				go func() {
					_, err := n.ReadIndex(ctx)
					readErr <- err
				}()

				select {
				case rd := <-n.readies:
					require.Equal(t, tt.wantDelay, time.Since(start))
					require.True(t, slices.ContainsFunc(rd.Messages, func(msg *raftpb.Message) bool {
						return msg.GetType() == tt.wantMsg && (len(msg.GetContext()) != 0 ||
							(tt.wantMsg == raftpb.MsgReadIndex && len(msg.GetEntries()) != 0))
					}), "Ready must carry the ReadIndex or its quorum heartbeat")
					if tt.proposal {
						require.Len(t, rd.Entries, 1)
						require.Equal(t, proposalData, rd.Entries[0].GetData())
					} else {
						require.Empty(t, rd.Entries)
					}
				case <-time.After(time.Second):
					t.Fatal("ReadIndex did not produce a Ready")
				}

				// This test only drives dispatch. No quorum replies were delivered.
				cancel()
				require.ErrorIs(t, <-readErr, context.Canceled)
			})
		})
	}
}
