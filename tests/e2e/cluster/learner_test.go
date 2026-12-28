//go:build e2e

package cluster

import (
	"context"
	"fmt"
	"math/big"

	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/pkg/testserver"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
)

// phantomPeer returns loopback addresses for a learner that is deliberately
// never started. The addresses come from the allocator instead of literals: a
// hand-picked number can be one a live node gets, which would point the leader's
// Raft transport at a real listener in the same cluster rather than at a dead
// address (EN-1784). AllocateDeadAddress claims the port for this process and
// leaves nothing listening on it, which is exactly what a peer that never starts
// needs.
func phantomPeer() (raftAddr, serviceAddr string, instanceID []byte) {
	identity := uuid.New()
	return testserver.AllocateDeadAddress(), testserver.AllocateDeadAddress(), identity[:]
}

func phantomCapabilities() []uint32 {
	return capabilities.IDsAsUint32(capabilities.SupportedIDs())
}

// waitForLearner polls the cluster state on the leader until the given node appears as a learner.
func waitForLearner(clusterClient clusterpb.ClusterServiceClient, leaderID uint64, learnerNodeID uint64) {
	Eventually(func(g Gomega) {
		state, err := clusterClient.GetClusterState(context.Background(), &clusterpb.GetClusterStateRequest{
			NodeId: leaderID,
		})
		g.Expect(err).To(Succeed())

		var found bool
		for _, nodeInfo := range state.Nodes {
			if nodeInfo.Id == learnerNodeID {
				g.Expect(nodeInfo.Suffrage).To(Equal("Learner"))
				found = true
			}
		}
		g.Expect(found).To(BeTrue(), fmt.Sprintf("Node %d should appear as a learner", learnerNodeID))
	}).Should(Succeed())
}

var _ = Describe("Learner node", func() {
	const countInstances = 3

	Context("When adding a learner via AddLearner RPC", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)

			raftAddr, serviceAddr, instanceID := phantomPeer()

			_, err := servers[*leaderID-1].ClusterClient.AddLearner(ctx, &clusterpb.AddLearnerRequest{
				NodeId:         4,
				RaftAddress:    raftAddr,
				ServiceAddress: serviceAddr,
				InstanceId:     instanceID,
				Capabilities:   phantomCapabilities(),
			})
			Expect(err).To(Succeed())

			waitForLearner(servers[*leaderID-1].ClusterClient, *leaderID, 4)
		})

		AfterAll(func() { // codespell:ignore afterall -- Ginkgo API name.
			testutil.StopServers(ctx, servers)
		})

		It("should show the learner in cluster status", func() {
			lid := *leaderID
			state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{
				NodeId: lid,
			})
			Expect(err).To(Succeed())

			var learnerFound bool
			for _, nodeInfo := range state.Nodes {
				if nodeInfo.Id == 4 {
					Expect(nodeInfo.Suffrage).To(Equal("Learner"))
					learnerFound = true
				}
			}
			Expect(learnerFound).To(BeTrue(), "Node 4 should appear as a learner in cluster state")
		})

		It("should have 4 nodes total (3 voters + 1 learner)", func() {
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
			Expect(learnerCount).To(Equal(1), "should have 1 learner")
		})

		It("should reject leadership transfer to the learner", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.TransferLeadership(ctx, &clusterpb.TransferLeadershipRequest{
				Transferee: 4,
			})
			Expect(err).To(HaveOccurred())
		})

		It("should continue to accept transactions with a learner in configuration", func() {
			lid := *leaderID
			ledgerName := "learner-test-ledger"

			_, err := servers[lid-1].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())

			for i := range 5 {
				_, err := servers[lid-1].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction(ledgerName, []*commonpb.Posting{
					actions.NewPosting("world", fmt.Sprintf("user-%d", i), big.NewInt(100), "USD"),
				}, nil, nil)))
				Expect(err).To(Succeed())
			}

			followerID := ((lid + 1) % countInstances) + 1
			Eventually(func(g Gomega) {
				ledgers, err := actions.ListLedgers(ctx, servers[followerID-1].Client)
				g.Expect(err).To(Succeed())
				_, found := ledgers[ledgerName]
				g.Expect(found).To(BeTrue())
			}).Should(Succeed())
		})

		It("should allow leadership transfer to a voter", func() {
			lid := *leaderID
			followerID := ((lid + 1) % countInstances) + 1

			Eventually(func() error {
				_, err := servers[lid-1].ClusterClient.TransferLeadership(ctx, &clusterpb.TransferLeadershipRequest{
					Transferee: followerID,
				})
				return err
			}, "10s").Should(Succeed())

			Eventually(servers[followerID-1]).Should(HaveALeader(nil))
		})
	})

	Context("When promoting a learner via PromoteLearner RPC", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)

			raftAddr, serviceAddr, instanceID := phantomPeer()

			_, err := servers[*leaderID-1].ClusterClient.AddLearner(ctx, &clusterpb.AddLearnerRequest{
				NodeId:         4,
				RaftAddress:    raftAddr,
				ServiceAddress: serviceAddr,
				InstanceId:     instanceID,
				Capabilities:   phantomCapabilities(),
			})
			Expect(err).To(Succeed())

			waitForLearner(servers[*leaderID-1].ClusterClient, *leaderID, 4)
		})

		AfterAll(func() { // codespell:ignore afterall -- Ginkgo API name.
			testutil.StopServers(ctx, servers)
		})

		It("should promote the learner to voter", func() {
			lid := *leaderID
			_, err := servers[lid-1].ClusterClient.PromoteLearner(ctx, &clusterpb.PromoteLearnerRequest{
				NodeId: 4,
			})
			Expect(err).To(Succeed())

			Eventually(func(g Gomega) {
				state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
				g.Expect(err).To(Succeed())
				for _, n := range state.Nodes {
					if n.Id == 4 {
						g.Expect(n.Suffrage).To(Equal("Voter"))
						return
					}
				}
				g.Expect(false).To(BeTrue(), "Node 4 should be in cluster state")
			}).Should(Succeed())
		})

		It("should have 4 voters after promotion", func() {
			lid := *leaderID
			state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
			Expect(err).To(Succeed())

			voterCount := 0
			for _, n := range state.Nodes {
				if n.Suffrage == "Voter" {
					voterCount++
				}
			}
			Expect(voterCount).To(Equal(4), "should have 4 voters after promotion")
		})

		It("should forward promote-learner from follower to leader", func() {
			lid := *leaderID

			raftAddr, serviceAddr, instanceID := phantomPeer()

			_, err := servers[lid-1].ClusterClient.AddLearner(ctx, &clusterpb.AddLearnerRequest{
				NodeId:         5,
				RaftAddress:    raftAddr,
				ServiceAddress: serviceAddr,
				InstanceId:     instanceID,
				Capabilities:   phantomCapabilities(),
			})
			Expect(err).To(Succeed())
			waitForLearner(servers[lid-1].ClusterClient, lid, 5)

			followerID := ((lid + 1) % countInstances) + 1
			_, err = servers[followerID-1].ClusterClient.PromoteLearner(ctx, &clusterpb.PromoteLearnerRequest{
				NodeId: 5,
			})
			Expect(err).To(Succeed())

			Eventually(func(g Gomega) {
				state, err := servers[lid-1].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
				g.Expect(err).To(Succeed())
				for _, n := range state.Nodes {
					if n.Id == 5 {
						g.Expect(n.Suffrage).To(Equal("Voter"))
						return
					}
				}
				g.Expect(false).To(BeTrue(), "Node 5 should be in cluster state")
			}).Should(Succeed())
		})
	})

	Context("Auto-promotion of learner nodes via bootstrap/join", Ordered, func() {
		var (
			ctx     context.Context
			servers []*testutil.ServiceWithClient
		)

		BeforeAll(func() {
			ctx, servers, _, _ = testutil.SetupMultiNodeCluster(countInstances)
		})

		AfterAll(func() { // codespell:ignore afterall -- Ginkgo API name.
			testutil.StopServers(ctx, servers)
		})

		It("should have all nodes as voters after auto-promotion", func() {
			state, err := servers[0].ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
			Expect(err).To(Succeed())

			Expect(state.Nodes).To(HaveLen(countInstances))
			for _, n := range state.Nodes {
				Expect(n.Suffrage).To(Equal("Voter"), fmt.Sprintf("Node %d should be a voter", n.Id))
			}
		})

		It("should accept transactions through all nodes after auto-promotion", func() {
			ledgerName := "auto-promote-test"
			_, err := servers[0].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(ledgerName, nil)))
			Expect(err).To(Succeed())

			for i := range countInstances {
				_, err := servers[i].Client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction(ledgerName, []*commonpb.Posting{
					actions.NewPosting("world", fmt.Sprintf("user-%d", i), big.NewInt(100), "USD"),
				}, nil, nil)))
				Expect(err).To(Succeed(), "Failed to create transaction through node %d", i+1)
			}
		})
	})

	Context("Learner edge cases", Ordered, func() {
		var (
			ctx      context.Context
			servers  []*testutil.ServiceWithClient
			leaderID *uint64
		)

		BeforeAll(func() {
			ctx, servers, _, leaderID = testutil.SetupMultiNodeCluster(countInstances)
		})

		AfterAll(func() { // codespell:ignore afterall -- Ginkgo API name.
			testutil.StopServers(ctx, servers)
		})

		It("should reject duplicate add-learner", func() {
			lid := *leaderID
			raftAddr, serviceAddr, instanceID := phantomPeer()

			_, err := servers[lid-1].ClusterClient.AddLearner(ctx, &clusterpb.AddLearnerRequest{
				NodeId:         4,
				RaftAddress:    raftAddr,
				ServiceAddress: serviceAddr,
				InstanceId:     instanceID,
				Capabilities:   phantomCapabilities(),
			})
			Expect(err).To(Succeed())

			waitForLearner(servers[lid-1].ClusterClient, lid, 4)

			_, err = servers[lid-1].ClusterClient.AddLearner(ctx, &clusterpb.AddLearnerRequest{
				NodeId:         4,
				RaftAddress:    raftAddr,
				ServiceAddress: serviceAddr,
				InstanceId:     instanceID,
				Capabilities:   phantomCapabilities(),
			})
			Expect(err).To(HaveOccurred())
		})

		It("should forward add-learner from follower to leader", func() {
			lid := *leaderID
			followerID := ((lid + 1) % countInstances) + 1

			raftAddr, serviceAddr, instanceID := phantomPeer()

			_, err := servers[followerID-1].ClusterClient.AddLearner(ctx, &clusterpb.AddLearnerRequest{
				NodeId:         5,
				RaftAddress:    raftAddr,
				ServiceAddress: serviceAddr,
				InstanceId:     instanceID,
				Capabilities:   phantomCapabilities(),
			})
			Expect(err).To(Succeed())

			waitForLearner(servers[lid-1].ClusterClient, lid, 5)
		})
	})
})
