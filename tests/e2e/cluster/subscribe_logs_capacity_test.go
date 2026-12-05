//go:build e2e

package cluster

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
)

var _ = Describe("SubscribeLogs capacity", func() {
	It("rejects the ninth stream and reuses a slot after cancellation", func() {
		clusterCtx, servers, _, _ := testutil.SetupMultiNodeCluster(1)
		DeferCleanup(func() { testutil.StopServers(clusterCtx, servers) })
		ctx, cancel := context.WithTimeout(clusterCtx, 30*time.Second)
		DeferCleanup(cancel)
		client := servers[0].Client

		created, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("",
			actions.CreateLedgerAction("subscription-capacity", nil)))
		Expect(err).To(Succeed())
		Expect(created.GetLogs()).To(HaveLen(1))
		sequence := created.GetLogs()[0].GetSequence()
		request := &servicepb.SubscribeLogsRequest{AfterSequence: sequence - 1}

		stops := make([]context.CancelFunc, 0, 8)
		DeferCleanup(func() {
			for _, stop := range stops {
				stop()
			}
		})
		for range 8 {
			streamCtx, stop := context.WithCancel(ctx)
			stops = append(stops, stop)
			stream, err := client.SubscribeLogs(streamCtx, request)
			Expect(err).To(Succeed())
			log, err := stream.Recv()
			Expect(err).To(Succeed())
			Expect(log.GetSequence()).To(Equal(sequence))
		}

		ninth, err := client.SubscribeLogs(ctx, request)
		Expect(err).To(Succeed())
		_, err = ninth.Recv()
		Expect(status.Code(err)).To(Equal(codes.ResourceExhausted))

		stops[0]()
		Eventually(func(g Gomega) {
			attemptCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			replacement, err := client.SubscribeLogs(attemptCtx, request)
			g.Expect(err).To(Succeed())
			log, err := replacement.Recv()
			g.Expect(err).To(Succeed())
			g.Expect(log.GetSequence()).To(Equal(sequence))
		}).Within(10 * time.Second).ProbeEvery(100 * time.Millisecond).Should(Succeed())
	})
})
