//go:build e2e

package cluster

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
)

var _ = Describe("SubscribeLogs on a follower", func() {
	It("serves live committed logs in both read-consistency modes and resumes from the client cursor", func() {
		clusterCtx, servers, _, leaderID := testutil.SetupMultiNodeCluster(3)
		DeferCleanup(func() { testutil.StopServers(clusterCtx, servers) })
		leader := servers[*leaderID-1]
		follower := servers[*leaderID%3]
		state, err := follower.ClusterClient.GetClusterState(clusterCtx, &clusterpb.GetClusterStateRequest{NodeId: follower.NodeID})
		Expect(err).To(Succeed())
		Expect(state.GetLocalNode()).To(Equal(follower.NodeID))
		Expect(state.GetLeader()).NotTo(Equal(follower.NodeID))
		recvThrough := func(stream servicepb.BucketService_SubscribeLogsClient, after, target uint64) {
			for {
				log, err := stream.Recv()
				Expect(err).To(Succeed())
				Expect(log.GetSequence()).To(BeNumerically(">", after))
				Expect(log.GetSequence()).To(BeNumerically("<=", target))
				if log.GetSequence() == target {
					return
				}
				after = log.GetSequence()
			}
		}

		for _, consistency := range []string{"linearizable", "stale"} {
			By("reading from the follower with " + consistency + " consistency")
			ctx, cancel := context.WithTimeout(clusterCtx, 30*time.Second)
			DeferCleanup(cancel)
			if consistency == "stale" {
				ctx = metadata.AppendToOutgoingContext(ctx, "x-consistency", "stale")
			}

			create := func(suffix string) *commonpb.Log {
				resp, err := leader.Client.Apply(ctx, servicepb.UnsignedApplyRequest("",
					actions.CreateLedgerAction(fmt.Sprintf("subscription-follower-%s-%s", consistency, suffix), nil)))
				Expect(err).To(Succeed())
				Expect(resp.GetLogs()).To(HaveLen(1))

				return resp.GetLogs()[0]
			}

			first := create("first")
			streamCtx, stopStream := context.WithCancel(ctx)
			DeferCleanup(stopStream)
			stream, err := follower.Client.SubscribeLogs(streamCtx, &servicepb.SubscribeLogsRequest{AfterSequence: first.GetSequence() - 1})
			Expect(err).To(Succeed())
			recvThrough(stream, first.GetSequence()-1, first.GetSequence())

			second := create("second")
			recvThrough(stream, first.GetSequence(), second.GetSequence())
			stopStream()

			// A reconnected stream starts strictly after the last processed sequence.
			resume, err := follower.Client.SubscribeLogs(ctx, &servicepb.SubscribeLogsRequest{AfterSequence: second.GetSequence()})
			Expect(err).To(Succeed())
			third := create("third")
			recvThrough(resume, second.GetSequence(), third.GetSequence())
			cancel()
		}
	})

	It("continues or resumes from the processed cursor when its leader becomes a follower", func() {
		clusterCtx, servers, _, leaderID := testutil.SetupMultiNodeCluster(3)
		DeferCleanup(func() { testutil.StopServers(clusterCtx, servers) })
		ctx, cancel := context.WithTimeout(clusterCtx, 45*time.Second)
		DeferCleanup(cancel)
		oldLeader := servers[*leaderID-1]
		newLeaderID := *leaderID%3 + 1
		newLeader := servers[newLeaderID-1]

		first, err := oldLeader.Client.Apply(ctx, servicepb.UnsignedApplyRequest("",
			actions.CreateLedgerAction("subscription-before-transfer", nil)))
		Expect(err).To(Succeed())
		Expect(first.GetLogs()).To(HaveLen(1))
		cursor := first.GetLogs()[0].GetSequence() - 1
		stream, err := oldLeader.Client.SubscribeLogs(ctx, &servicepb.SubscribeLogsRequest{AfterSequence: cursor})
		Expect(err).To(Succeed())
		log, err := stream.Recv()
		Expect(err).To(Succeed())
		Expect(log.GetSequence()).To(Equal(first.GetLogs()[0].GetSequence()))
		cursor = log.GetSequence()

		_, err = oldLeader.ClusterClient.TransferLeadership(ctx, &clusterpb.TransferLeadershipRequest{Transferee: newLeaderID})
		Expect(err).To(Succeed())
		Eventually(func(g Gomega) uint64 {
			state, err := oldLeader.ClusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{NodeId: oldLeader.NodeID})
			g.Expect(err).To(Succeed())
			return state.GetLeader()
		}).Within(10 * time.Second).Should(Equal(newLeaderID))

		var second *servicepb.ApplyResponse
		Eventually(func(g Gomega) {
			var err error
			second, err = newLeader.Client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.CreateLedgerAction("subscription-after-transfer", nil)))
			g.Expect(err).To(Succeed())
		}).Within(10 * time.Second).Should(Succeed())
		Expect(second.GetLogs()).To(HaveLen(1))
		target := second.GetLogs()[0].GetSequence()

		resumed := false
		for cursor < target {
			log, err = stream.Recv()
			if status.Code(err) == codes.Unavailable {
				Expect(resumed).To(BeFalse(), "one reconnection should suffice after leadership transfer")
				resumed = true
				stream, err = newLeader.Client.SubscribeLogs(ctx, &servicepb.SubscribeLogsRequest{AfterSequence: cursor})
				Expect(err).To(Succeed())
				continue
			}
			Expect(err).To(Succeed())
			Expect(log.GetSequence()).To(BeNumerically(">", cursor))
			Expect(log.GetSequence()).To(BeNumerically("<=", target))
			cursor = log.GetSequence()
		}
		Expect(cursor).To(Equal(target))
	})
})
