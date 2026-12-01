//go:build e2e

package cluster

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/metadata"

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
})
