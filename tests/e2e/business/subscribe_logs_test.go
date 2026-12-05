//go:build e2e

package business

import (
	"context"
	"math/big"
	"time"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ = Describe("SubscribeLogs", func() {
	It("delivers historical and new committed logs in global sequence order", func() {
		const firstLedger = "subscribe-logs-first"
		const secondLedger = "subscribe-logs-second"

		firstCreated, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
			actions.CreateLedgerAction(firstLedger, nil)))
		Expect(err).To(Succeed())
		secondCreated, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
			actions.CreateLedgerAction(secondLedger, nil)))
		Expect(err).To(Succeed())
		firstApplied, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
			actions.CreateForceTransactionAction(firstLedger, []*commonpb.Posting{
				actions.NewPosting("world", "alice", big.NewInt(1), "USD"),
			}, nil)))
		Expect(err).To(Succeed())
		secondApplied, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
			actions.CreateForceTransactionAction(secondLedger, []*commonpb.Posting{
				actions.NewPosting("world", "bob", big.NewInt(1), "USD"),
			}, nil)))
		Expect(err).To(Succeed())

		committed := []*commonpb.Log{
			firstCreated.GetLogs()[0], secondCreated.GetLogs()[0],
			firstApplied.GetLogs()[0], secondApplied.GetLogs()[0],
		}
		Expect(committed[0].GetSequence()).To(BeNumerically(">", 0))
		for i := 1; i < len(committed); i++ {
			Expect(committed[i].GetSequence()).To(BeNumerically(">", committed[i-1].GetSequence()))
		}

		ctx, cancel := context.WithTimeout(sharedCtx, 10*time.Second)
		defer cancel()
		stream, err := sharedClient.SubscribeLogs(ctx, &servicepb.SubscribeLogsRequest{
			AfterSequence: committed[0].GetSequence() - 1,
		})
		Expect(err).To(Succeed())

		matched := 0
		previousSequence := committed[0].GetSequence() - 1
		for matched < len(committed) {
			log, err := stream.Recv()
			Expect(err).To(Succeed())
			Expect(log.GetSequence()).To(BeNumerically(">", previousSequence))
			previousSequence = log.GetSequence()
			if log.GetSequence() != committed[matched].GetSequence() {
				continue // Another suite process may commit between our logs.
			}
			Expect(log.GetPayload()).To(Equal(committed[matched].GetPayload()))
			matched++
		}
		Expect(committed[0].GetPayload().GetCreateLedger()).NotTo(BeNil())
		Expect(committed[1].GetPayload().GetCreateLedger()).NotTo(BeNil())
		Expect(committed[2].GetPayload().GetApply().GetLedgerName()).To(Equal(firstLedger))
		Expect(committed[3].GetPayload().GetApply().GetLedgerName()).To(Equal(secondLedger))

		liveApplied, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
			actions.CreateForceTransactionAction(firstLedger, []*commonpb.Posting{
				actions.NewPosting("world", "carol", big.NewInt(2), "USD"),
			}, nil)))
		Expect(err).To(Succeed())
		Expect(liveApplied.GetLogs()).To(HaveLen(1))
		liveLog := liveApplied.GetLogs()[0]
		Expect(liveLog.GetSequence()).To(BeNumerically(">", previousSequence))
		for {
			log, err := stream.Recv()
			Expect(err).To(Succeed())
			Expect(log.GetSequence()).To(BeNumerically(">", previousSequence))
			previousSequence = log.GetSequence()
			if log.GetSequence() == liveLog.GetSequence() {
				Expect(log.GetPayload()).To(Equal(liveLog.GetPayload()))
				break
			}
			// Other suite processes may commit while this subscription is open.
			Expect(log.GetSequence()).To(BeNumerically("<", liveLog.GetSequence()))
		}

		cancel()
		for {
			_, err := stream.Recv()
			if err != nil {
				Expect(status.Code(err)).To(Equal(codes.Canceled))
				break
			}
		}
	})
})
