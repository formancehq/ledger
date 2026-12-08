//go:build e2e

package cluster

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/proto/clusterbootstrappb"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// waitForNodeRemoved polls the cluster state on the leader until the given node is no longer present.
func waitForNodeRemoved(clusterClient clusterpb.ClusterServiceClient, leaderID uint64, removedNodeID uint64) {
	Eventually(func(g Gomega) {
		state, err := clusterClient.GetClusterState(context.Background(), &clusterpb.GetClusterStateRequest{
			NodeId: leaderID,
		})
		g.Expect(err).To(Succeed())

		for _, nodeInfo := range state.Nodes {
			g.Expect(nodeInfo.Id).NotTo(Equal(removedNodeID),
				fmt.Sprintf("Node %d should no longer appear in cluster state", removedNodeID))
		}
	}).Should(Succeed())
}

var _ = Describe("Remove node", func() {
	const countInstances = 3

	Context("When removing a follower voter via RemoveNode RPC", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)
		})

		AfterAll(func() {
			testutil.StopServers(ctx, servers)
		})

		It("should remove a follower from the cluster", func() {
			lid := *leaderID
			// Pick a follower to remove
			followerID := uint64(((lid) % countInstances) + 1)
			state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{NodeId: lid})
			Expect(err).To(Succeed())
			var leaderRaftAddress string
			for _, peer := range state.GetNodes() {
				if peer.GetId() == lid {
					leaderRaftAddress = peer.GetRaftAddress()
				}
			}
			Expect(leaderRaftAddress).NotTo(BeEmpty())
			bootstrapConn, err := grpc.NewClient(leaderRaftAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
			Expect(err).To(Succeed())
			DeferCleanup(func() { Expect(bootstrapConn.Close()).To(Succeed()) })
			bootstrapClient := clusterbootstrappb.NewClusterBootstrapServiceClient(bootstrapConn)
			bootstrapCtx := metadata.AppendToOutgoingContext(ctx, node.MetadataKeyClusterID, "test-cluster")
			peers, err := bootstrapClient.GetPeers(bootstrapCtx, &clusterbootstrappb.GetPeersRequest{})
			Expect(err).To(Succeed())
			var removedPeer *clusterbootstrappb.PeerInfo
			for _, peer := range peers.GetPeers() {
				if peer.GetId() == followerID {
					removedPeer = peer
				}
			}
			Expect(removedPeer).NotTo(BeNil())

			_, err = servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: followerID,
			})
			Expect(err).To(Succeed())

			waitForNodeRemoved(servers[lid-1].ClusterClient, lid, followerID)
			_, err = bootstrapClient.JoinAsLearner(bootstrapCtx, &clusterbootstrappb.JoinAsLearnerRequest{
				NodeId:         followerID,
				RaftAddress:    removedPeer.GetRaftAddress(),
				ServiceAddress: removedPeer.GetServiceAddress(),
				InstanceId:     removedPeer.GetInstanceId(),
			})
			Expect(status.Code(err)).To(Equal(codes.FailedPrecondition))
			Expect(status.Convert(err).Message()).To(ContainSubstring(fmt.Sprintf("node %d (instance %x) was previously removed", followerID, removedPeer.GetInstanceId())))
			Expect(status.Convert(err).Message()).To(ContainSubstring("Provision a replacement with a new WAL and instance ID"))
			Expect(status.Convert(err).Message()).NotTo(ContainSubstring("forget-removed"))
		})

		It("should have 2 nodes after removal", func() {
			lid := *leaderID
			state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{
				NodeId: lid,
			})
			Expect(err).To(Succeed())
			Expect(state.Nodes).To(HaveLen(2), "should have 2 nodes after removal")
		})

		It("should continue to accept transactions after removal", func() {
			lid := *leaderID
			ledgerName := "remove-voter-test"

			_, err := servers[lid-1].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())

			for i := range 3 {
				_, err := servers[lid-1].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction(ledgerName, []*commonpb.Posting{
					actions.NewPosting("world", fmt.Sprintf("user-%d", i), big.NewInt(100), "USD"),
				}, nil, nil)))
				Expect(err).To(Succeed())
			}
		})
	})

	Context("When removing a learner via RemoveNode RPC", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)

			// Add a learner node (phantom, not a real process)
			raftAddr, serviceAddr, instanceID := phantomPeer()

			_, err := servers[*leaderID-1].ClusterClient.AddLearner(ctx, &clusterpb.AddLearnerRequest{
				NodeId:         4,
				RaftAddress:    raftAddr,
				ServiceAddress: serviceAddr,
				InstanceId:     instanceID,
				Capabilities:   capabilities.IDsAsUint32(capabilities.SupportedIDs()),
			})
			Expect(err).To(Succeed())

			waitForLearner(servers[*leaderID-1].ClusterClient, *leaderID, 4)
		})

		AfterAll(func() {
			testutil.StopServers(ctx, servers)
		})

		It("should remove the learner from the cluster", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: 4,
			})
			Expect(err).To(Succeed())

			waitForNodeRemoved(servers[lid-1].ClusterClient, lid, 4)
		})

		It("should have 3 voters and 0 learners after learner removal", func() {
			lid := *leaderID
			state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{
				NodeId: lid,
			})
			Expect(err).To(Succeed())

			var (
				voterCount   int
				learnerCount int
			)
			for _, nodeInfo := range state.Nodes {
				switch nodeInfo.Suffrage {
				case "Voter":
					voterCount++
				case "Learner":
					learnerCount++
				}
			}
			Expect(voterCount).To(Equal(3), "should have 3 voters")
			Expect(learnerCount).To(Equal(0), "should have 0 learners")
		})
	})

	Context("When force-removing a stopped follower", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)
		})

		AfterAll(func() {
			testutil.StopServers(ctx, servers)
		})

		It("should force-remove a stopped follower from the cluster", func() {
			lid := *leaderID
			// Pick a follower to stop and force-remove
			followerIdx := int(((lid) % countInstances))
			followerID := servers[followerIdx].NodeID

			// Stop the follower
			testutil.StopNode(ctx, servers[followerIdx])

			// Force-remove the stopped follower via the leader
			_, err := servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: followerID,
				Force:  true,
			})
			Expect(err).To(Succeed())

			waitForNodeRemoved(servers[lid-1].ClusterClient, lid, followerID)
		})

		It("should continue to accept transactions with remaining 2 nodes", func() {
			lid := *leaderID
			ledgerName := "force-remove-test"

			_, err := servers[lid-1].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())

			for i := range 3 {
				_, err := servers[lid-1].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction(ledgerName, []*commonpb.Posting{
					actions.NewPosting("world", fmt.Sprintf("user-%d", i), big.NewInt(100), "USD"),
				}, nil, nil)))
				Expect(err).To(Succeed())
			}
		})
	})

	Context("When force-removing causes quorum restoration", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)
		})

		AfterAll(func() {
			testutil.StopServers(ctx, servers)
		})

		It("should restore quorum by force-removing both stopped followers", func() {
			lid := *leaderID

			// Activation holds the membership coordinator until its proposal applies.
			// Finish it while the cluster still has quorum before stopping voters.
			Eventually(func(g Gomega) {
				response, err := servers[lid-1].Client.Discovery(ctx, &servicepb.DiscoveryRequest{})
				g.Expect(err).To(Succeed())
				g.Expect(capabilities.ActiveIDs(response.GetClusterPolicy())).To(ConsistOf(capabilities.IDsAsUint32(capabilities.SupportedIDs())))
			}).Within(30 * time.Second).Should(Succeed())

			// Stop both followers
			var followerIDs []uint64
			for _, srv := range servers {
				if srv.NodeID != lid {
					followerIDs = append(followerIDs, srv.NodeID)
					testutil.StopNode(ctx, srv)
				}
			}
			Expect(followerIDs).To(HaveLen(2))

			// Force-remove both stopped followers. The deadline turns a hang into
			// a failure here instead of consuming the suite timeout. No
			// membership change is pending at this point; preemption and late
			// commits are covered by the force-removal tests in internal/infra/node.
			for _, fid := range followerIDs {
				removeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				_, err := servers[lid-1].ClusterClient.RemoveNode(removeCtx, &clusterpb.RemoveNodeRequest{
					NodeId: fid,
					Force:  true,
				})
				cancel()
				Expect(err).To(Succeed())
			}

			// Verify leader can operate as single-node cluster
			Eventually(func(g Gomega) {
				state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{
					NodeId: lid,
				})
				g.Expect(err).To(Succeed())
				g.Expect(state.Nodes).To(HaveLen(1))
			}).Should(Succeed())
		})

		It("should accept writes as a single-node cluster", func() {
			lid := *leaderID
			ledgerName := "quorum-restore-test"

			_, err := servers[lid-1].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())

			_, err = servers[lid-1].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction(ledgerName, []*commonpb.Posting{
				actions.NewPosting("world", "alice", big.NewInt(500), "USD"),
			}, nil, nil)))
			Expect(err).To(Succeed())
		})
	})

	Context("ForceRemoveNode edge cases", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)
		})

		AfterAll(func() {
			testutil.StopServers(ctx, servers)
		})

		It("should reject force-removing the leader itself", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: lid,
				Force:  true,
			})
			Expect(err).To(HaveOccurred())
		})

		// An absent node with no pending addition is already removed: the
		// call succeeds without changing the membership.
		It("should succeed without change when force-removing a non-existent node", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: 99,
				Force:  true,
			})
			Expect(err).NotTo(HaveOccurred())
			state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
			Expect(err).NotTo(HaveOccurred())
			Expect(state.GetNodes()).To(HaveLen(countInstances))
		})

		It("should reject force-removing with zero node ID", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: 0,
				Force:  true,
			})
			Expect(err).To(HaveOccurred())
		})
	})

	Context("RemoveNode edge cases", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)
		})

		AfterAll(func() {
			testutil.StopServers(ctx, servers)
		})

		It("should reject removing the leader itself", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: lid,
			})
			Expect(err).To(HaveOccurred())
		})

		It("should succeed without change when removing a node that is not in the cluster", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: 99,
			})
			Expect(err).NotTo(HaveOccurred())
			state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
			Expect(err).NotTo(HaveOccurred())
			Expect(state.GetNodes()).To(HaveLen(countInstances))
		})

		It("should reject removing with zero node ID", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: 0,
			})
			Expect(err).To(HaveOccurred())
		})

		It("should forward remove-node from follower to leader", func() {
			lid := *leaderID

			// Add a learner to remove
			raftAddr, serviceAddr, instanceID := phantomPeer()

			_, err := servers[lid-1].ClusterClient.AddLearner(ctx, &clusterpb.AddLearnerRequest{
				NodeId:         6,
				RaftAddress:    raftAddr,
				ServiceAddress: serviceAddr,
				InstanceId:     instanceID,
				Capabilities:   capabilities.IDsAsUint32(capabilities.SupportedIDs()),
			})
			Expect(err).To(Succeed())
			waitForLearner(servers[lid-1].ClusterClient, lid, 6)

			// Send remove request via a follower
			followerID := ((lid) % countInstances) + 1
			_, err = servers[followerID-1].ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{
				NodeId: 6,
			})
			Expect(err).To(Succeed())

			waitForNodeRemoved(servers[lid-1].ClusterClient, lid, 6)
		})
	})
})
