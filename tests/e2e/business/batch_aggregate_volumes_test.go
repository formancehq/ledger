//go:build e2e

package business

import (
	"math/big"
	"sync"
	"sync/atomic"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

// EN-1480: a reconciliation rule compares a PSP ledger (written by
// Connectivity) with a product ledger. Every settlement below lands on both
// ledgers in one Apply, so at any consistent cut the two balances are equal.
// Two separate AggregateVolumes calls can observe different cuts; one
// BatchAggregateVolumes call cannot.
var _ = Describe("BatchAggregateVolumes", Ordered, func() {
	const (
		pspLedger     = "batch-agg-psp"
		productLedger = "batch-agg-product"
		asset         = "USD/2"
	)

	// The PSP item consults the has-asset index, so it takes the aligned
	// index-snapshot path; the product item is served by the main store
	// alone. One batch therefore covers both read paths.
	pspFilter := actions.AndFilter(
		actions.AddressPrefixFilter("psp:"),
		&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_AccountHasAsset{
			AccountHasAsset: &commonpb.AccountHasAssetCondition{AssetBase: "USD", Precision: 2},
		}},
	)
	productFilter := actions.AddressPrefixFilter("product:")

	settle := func(amount int64) {
		GinkgoHelper()
		_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("",
			actions.CreateForceTransactionAction(pspLedger, []*commonpb.Posting{
				actions.NewPosting("world", "psp:cash", big.NewInt(amount), asset),
			}, nil),
			actions.CreateForceTransactionAction(productLedger, []*commonpb.Posting{
				actions.NewPosting("world", "product:cash", big.NewInt(amount), asset),
			}, nil),
		))
		Expect(err).To(Succeed())
	}

	balanceOf := func(result *commonpb.AggregateResult) *big.Int {
		GinkgoHelper()
		total := new(big.Int)
		for _, v := range result.GetVolumes() {
			in, ok := new(big.Int).SetString(v.GetInput().DecimalString(), 10)
			Expect(ok).To(BeTrue())
			out, ok := new(big.Int).SetString(v.GetOutput().DecimalString(), 10)
			Expect(ok).To(BeTrue())
			total.Add(total, in.Sub(in, out))
		}

		return total
	}

	readSeparately := func() (*big.Int, *big.Int) {
		GinkgoHelper()
		psp, err := sharedClient.AggregateVolumes(sharedCtx, &servicepb.AggregateVolumesRequest{Ledger: pspLedger, Filter: pspFilter})
		Expect(err).To(Succeed())
		product, err := sharedClient.AggregateVolumes(sharedCtx, &servicepb.AggregateVolumesRequest{Ledger: productLedger, Filter: productFilter})
		Expect(err).To(Succeed())

		return balanceOf(psp), balanceOf(product)
	}

	readBatch := func() (*big.Int, *big.Int, uint64) {
		GinkgoHelper()
		resp, err := sharedClient.BatchAggregateVolumes(sharedCtx, &servicepb.BatchAggregateVolumesRequest{
			Items: []*servicepb.AggregateVolumesItem{
				{Ledger: pspLedger, Filter: pspFilter},
				{Ledger: productLedger, Filter: productFilter},
			},
		})
		Expect(err).To(Succeed())
		Expect(resp.GetResults()).To(HaveLen(2))

		return balanceOf(resp.GetResults()[0]), balanceOf(resp.GetResults()[1]), resp.GetLogSequence()
	}

	// expectSingleCallResults checks query-semantic equivalence: each batch
	// item answers exactly as AggregateVolumes on the same ledger, filter and
	// options. Nothing writes to these ledgers while it runs, so the single
	// calls read the batch's cut.
	expectSingleCallResults := func(items []*servicepb.AggregateVolumesItem) {
		GinkgoHelper()
		resp, err := sharedClient.BatchAggregateVolumes(sharedCtx, &servicepb.BatchAggregateVolumesRequest{Items: items})
		Expect(err).To(Succeed())
		Expect(resp.GetResults()).To(HaveLen(len(items)))
		for i, item := range items {
			single, err := sharedClient.AggregateVolumes(sharedCtx, &servicepb.AggregateVolumesRequest{
				Ledger:          item.GetLedger(),
				Filter:          item.GetFilter(),
				UseMaxPrecision: item.GetUseMaxPrecision(),
				GroupByPrefixes: item.GetGroupByPrefixes(),
				CollapseColors:  item.GetCollapseColors(),
			})
			Expect(err).To(Succeed())
			read := len(single.GetVolumes())
			for _, group := range single.GetGroups() {
				read += len(group.GetVolumes())
			}
			Expect(read).To(BeNumerically(">", 0), "item %d on %s must read some volumes", i, item.GetLedger())
			Expect(resp.GetResults()[i].EqualVT(single)).To(BeTrue(),
				"item %d on %s: batch %v, single call %v", i, item.GetLedger(), resp.GetResults()[i], single)
		}
	}

	BeforeAll(func() {
		for _, name := range []string{pspLedger, productLedger} {
			_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(name, nil)))
			Expect(err).To(Succeed())
		}
		_, err := sharedClient.Apply(sharedCtx, servicepb.UnsignedApplyRequest("", actions.CreateAccountAssetIndexAction(pspLedger)))
		Expect(err).To(Succeed())
		Expect(actions.WaitForAccountAssetIndexReady(sharedCtx, sharedClient, pspLedger)).To(Succeed())
		settle(100)
	})

	It("returns one result per item and the sequence it reflects", func() {
		psp, product, seq := readBatch()
		Expect(psp.String()).To(Equal("100"))
		Expect(product.String()).To(Equal("100"))
		Expect(seq).NotTo(BeZero())

		// This node has no response-signing key: the batch still carries its
		// audit anchor, and no attestation (EN-1873).
		resp, err := sharedClient.BatchAggregateVolumes(sharedCtx, &servicepb.BatchAggregateVolumesRequest{
			Items: []*servicepb.AggregateVolumesItem{{Ledger: pspLedger, Filter: pspFilter}},
		})
		Expect(err).To(Succeed())
		Expect(resp.GetAttestation()).To(BeNil())
		Expect(resp.GetAuditSequence()).NotTo(BeZero())
		Expect(resp.GetAuditHash()).NotTo(BeEmpty())

		settle(5)
		_, _, next := readBatch()
		Expect(next).To(BeNumerically(">", seq), "a later write must advance the batch's log sequence")
	})

	It("shows the skew of two separate calls when a write lands between them", func() {
		before, _, _ := readBatch()

		psp, err := sharedClient.AggregateVolumes(sharedCtx, &servicepb.AggregateVolumesRequest{Ledger: pspLedger, Filter: pspFilter})
		Expect(err).To(Succeed())
		settle(7)
		product, err := sharedClient.AggregateVolumes(sharedCtx, &servicepb.AggregateVolumesRequest{Ledger: productLedger, Filter: productFilter})
		Expect(err).To(Succeed())

		Expect(balanceOf(psp).String()).To(Equal(before.String()))
		Expect(new(big.Int).Sub(balanceOf(product), balanceOf(psp)).String()).To(Equal("7"),
			"two separate reads straddle the settlement: a false break of exactly its amount")

		pspAfter, productAfter, _ := readBatch()
		Expect(pspAfter.String()).To(Equal(productAfter.String()))
	})

	It("never observes a skewed cut while settlements land concurrently", func() {
		const settlements = 150

		var (
			done          atomic.Bool
			wg            sync.WaitGroup
			batchReads    int
			batchSkews    int
			separateReads int
			separateSkews int
			lastSeq       uint64
		)

		wg.Add(1)
		go func() {
			defer GinkgoRecover()
			defer wg.Done()
			defer done.Store(true)
			for range settlements {
				settle(1)
			}
		}()

		for !done.Load() {
			psp, product, seq := readBatch()
			batchReads++
			if psp.Cmp(product) != 0 {
				batchSkews++
			}
			Expect(seq).To(BeNumerically(">=", lastSeq))
			lastSeq = seq

			sepPSP, sepProduct := readSeparately()
			separateReads++
			if sepPSP.Cmp(sepProduct) != 0 {
				separateSkews++
			}
		}
		wg.Wait()

		AddReportEntry("EN-1480 skew under concurrent settlements", map[string]int{
			"batchReads": batchReads, "batchSkews": batchSkews,
			"separateReads": separateReads, "separateSkews": separateSkews,
		})
		GinkgoWriter.Printf("batch: %d reads, %d skewed; separate: %d reads, %d skewed\n",
			batchReads, batchSkews, separateReads, separateSkews)

		Expect(batchReads).To(BeNumerically(">", 0))
		Expect(batchSkews).To(BeZero(), "a batch must read every item at one cut")
	})

	// No item needs the read index: the batch reserves no reclaim floor, and
	// its filtered items open a plain index snapshot on demand. The product
	// ledger appears twice, once without a filter.
	It("answers items without an indexed filter like the single calls", func() {
		expectSingleCallResults([]*servicepb.AggregateVolumesItem{
			{Ledger: productLedger},
			{Ledger: productLedger, Filter: productFilter, CollapseColors: true},
			{Ledger: pspLedger, Filter: actions.AddressPrefixFilter("psp:"), GroupByPrefixes: []string{"psp:"}},
		})
	})

	// The indexed PSP item aligns the batch's index snapshot; the other
	// filtered item reuses it, and the PSP ledger appears twice.
	It("answers a batch mixing indexed, main-store and unfiltered items like the single calls", func() {
		expectSingleCallResults([]*servicepb.AggregateVolumesItem{
			{Ledger: pspLedger, Filter: pspFilter},
			{Ledger: productLedger, Filter: productFilter},
			{Ledger: pspLedger, UseMaxPrecision: true},
		})
	})

	It("rejects an empty, oversized or unnamed batch, an unknown checkpoint and an unknown ledger", func() {
		_, err := sharedClient.BatchAggregateVolumes(sharedCtx, &servicepb.BatchAggregateVolumesRequest{})
		Expect(status.Code(err)).To(Equal(codes.InvalidArgument))

		oversized := make([]*servicepb.AggregateVolumesItem, 65)
		for i := range oversized {
			oversized[i] = &servicepb.AggregateVolumesItem{Ledger: pspLedger}
		}
		_, err = sharedClient.BatchAggregateVolumes(sharedCtx, &servicepb.BatchAggregateVolumesRequest{Items: oversized})
		Expect(status.Code(err)).To(Equal(codes.InvalidArgument), "64 items at most")

		_, err = sharedClient.BatchAggregateVolumes(sharedCtx, &servicepb.BatchAggregateVolumesRequest{
			Items: []*servicepb.AggregateVolumesItem{{Ledger: pspLedger}, {Ledger: ""}},
		})
		Expect(status.Code(err)).To(Equal(codes.InvalidArgument), "every item names its ledger")

		_, err = sharedClient.BatchAggregateVolumes(sharedCtx, &servicepb.BatchAggregateVolumesRequest{
			Items:        []*servicepb.AggregateVolumesItem{{Ledger: pspLedger}},
			CheckpointId: 1 << 62,
		})
		Expect(status.Code(err)).To(Equal(codes.NotFound), "an unknown query checkpoint")

		_, err = sharedClient.BatchAggregateVolumes(sharedCtx, &servicepb.BatchAggregateVolumesRequest{
			Items: []*servicepb.AggregateVolumesItem{
				{Ledger: pspLedger},
				{Ledger: "batch-agg-missing"},
			},
		})
		Expect(status.Code(err)).To(Equal(codes.NotFound))
	})
})
