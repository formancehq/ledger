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
		name    string
		id      uint64
		wantMsg raftpb.MessageType
		queued  bool
	}{
		{name: "idle leader", id: 1, wantMsg: raftpb.MsgHeartbeat},
		{name: "idle follower", id: 2, wantMsg: raftpb.MsgReadIndex},
		{name: "already queued", id: 1, wantMsg: raftpb.MsgHeartbeat, queued: true},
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
					clusterCommandCh: make(chan *clusterCommand),
					pendingReads:     &SyncMap[string, *readIndexRequest]{},
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				readErr := make(chan error, 1)
				startRead := func() {
					go func() {
						_, err := n.ReadIndex(ctx)
						readErr <- err
					}()
				}

				start := time.Now()
				if tt.queued {
					// Queue the real ReadIndex command before orchestrate starts.
					// The middle select must consume it before reaching the inner one.
					n.clusterCommandCh = make(chan *clusterCommand, 1)
					startRead()
					synctest.Wait()
					require.Len(t, n.clusterCommandCh, 1)
				}

				stop := make(chan struct{})
				stopped := make(chan error, 1)
				go func() { stopped <- n.orchestrate(t.Context(), stop) }()
				defer func() {
					close(stop)
					require.NoError(t, <-stopped)
				}()
				if !tt.queued {
					synctest.Wait()
					startRead()
				}

				select {
				case rd := <-n.readies:
					require.Equal(t, time.Duration(0), time.Since(start))
					require.True(t, slices.ContainsFunc(rd.Messages, func(msg *raftpb.Message) bool {
						return msg.GetType() == tt.wantMsg && (len(msg.GetContext()) != 0 ||
							(tt.wantMsg == raftpb.MsgReadIndex && len(msg.GetEntries()) != 0))
					}), "Ready must carry the ReadIndex or its quorum heartbeat")
					require.Empty(t, rd.Entries)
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
