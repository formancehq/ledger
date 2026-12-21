package plan

import (
	"fmt"
	"testing"

	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// benchOrder describes a synthetic ledger-scoped Order: a ledger name plus
// N posting rows. Every posting adds two volume keys (source + destination)
// to per-order Coverage, plus the shared ledger + boundary keys — the
// shape a real CreateTransaction produces at admission.
type benchOrder struct {
	ledger   string
	postings int
}

// buildPerOrderCoverage mirrors what extractLedgerScopedNeeds does for a
// CreateTransaction: add the ledger + boundary + N*(source volume,
// destination volume) keys and their incarnation owners onto order-scoped Coverage.
func buildPerOrderCoverage(o benchOrder, orderIdx int) *Coverage {
	c := NewCoverage()

	ledgerBytes := domain.LedgerKey{Name: o.ledger}.Bytes()
	c.Add(dal.SubAttrLedger, ledgerBytes)
	c.Add(dal.SubAttrBoundary, ledgerBytes)

	for i := range o.postings {
		src := fmt.Sprintf("bench:src:%d:%d", orderIdx, i)
		dst := fmt.Sprintf("bench:dst:%d:%d", orderIdx, i)

		c.Add(dal.SubAttrVolume, domain.VolumeKey{
			AccountKey: domain.AccountKey{LedgerName: o.ledger, Account: src},
			Asset:      "USD/2",
		}.Bytes())
		c.Add(dal.SubAttrAccountIncarnation, (domain.AccountKey{LedgerName: o.ledger, Account: src}).Bytes())
		c.Add(dal.SubAttrAccountIncarnation, (domain.AccountKey{LedgerName: o.ledger, Account: dst}).Bytes())
		c.Add(dal.SubAttrVolume, domain.VolumeKey{
			AccountKey: domain.AccountKey{LedgerName: o.ledger, Account: dst},
			Asset:      "USD/2",
		}.Bytes())
	}

	return c
}

// benchmarkPipeline exercises the coverage pipeline shape used by admission:
//
//	extractPreloadNeeds → Build → applyBits
//
// It avoids proto marshalling and Raft altogether; the point is to measure
// the allocation cost of the coverage construction path in isolation.
func benchmarkPipeline(b *testing.B, orders int, postingsPerOrder int, incarnations, coldIncarnations bool) {
	b.Helper()

	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("bench")

	store, err := dal.NewStore(b.TempDir(), logger, meter, dal.DefaultConfig())
	if err != nil {
		b.Fatalf("dal.NewStore: %v", err)
	}
	b.Cleanup(func() { _ = store.Close() })

	attrs := attributes.New()
	c, err := cache.New(1_000_000, meter)
	if err != nil {
		b.Fatalf("cache.New: %v", err)
	}

	tracker := node.NewIndexTracker(1)
	p := NewBuilder(tracker, c, attrs, store, nil, logger, 0)

	// Existing owners have hot children with a birth token. Their incarnation is
	// either hot or cold; absent owners instead force durable absence checks
	// for dependent rows. Build resolves coverage without applying the seeds.
	specs := make([]benchOrder, orders)
	for i := range specs {
		specs[i] = benchOrder{
			ledger:   "bench-ledger",
			postings: postingsPerOrder,
		}
	}

	ops := make([]WriteOperation, orders)
	targets := make([][]byte, orders)

	// Warm the cache with the exact key set every iteration exercises.
	for orderIdx, spec := range specs {
		ledgerID, ledgerTag := attributes.MakeKey(domain.LedgerKey{Name: spec.ledger}.Bytes())
		c.Ledgers.Put(ledgerID, attributes.Entry[*commonpb.LedgerInfo]{Tag: ledgerTag, Data: &commonpb.LedgerInfo{}})
		c.Boundaries.Put(ledgerID, attributes.Entry[*raftcmdpb.LedgerBoundaries]{Tag: ledgerTag, Data: &raftcmdpb.LedgerBoundaries{}})

		for i := range spec.postings {
			src := fmt.Sprintf("bench:src:%d:%d", orderIdx, i)
			dst := fmt.Sprintf("bench:dst:%d:%d", orderIdx, i)

			for _, acct := range []string{src, dst} {
				account := domain.AccountKey{LedgerName: spec.ledger, Account: acct}
				accountID, accountTag := attributes.MakeKey(account.Bytes())
				if !incarnations {
					// The baseline models a known-absent owner; dependent reads
					// cannot use child entries from any previous lifetime.
					c.AccountIncarnations.Put(accountID, attributes.Entry[*commonpb.AccountIncarnation]{Tag: accountTag, Deleted: true})

					continue
				}
				incarnation := &commonpb.AccountIncarnation{BirthSequence: 1}
				if !coldIncarnations {
					c.AccountIncarnations.Put(accountID, attributes.Entry[*commonpb.AccountIncarnation]{Tag: accountTag, Data: incarnation})
				} else {
					batch := store.OpenWriteSession()
					if _, err := attrs.AccountIncarnation.Set(batch, account.Bytes(), incarnation); err != nil {
						b.Fatal(err)
					}
					if err := batch.Commit(); err != nil {
						b.Fatal(err)
					}
				}
				id, tag := attributes.MakeKey(domain.VolumeKey{AccountKey: account, Asset: "USD/2"}.Bytes())
				c.Volumes.Put(id, attributes.Entry[attributes.AccountValue[*raftcmdpb.VolumePair]]{Tag: tag, Data: attributes.AccountValue[*raftcmdpb.VolumePair]{Payload: &raftcmdpb.VolumePair{}, Birth: kv.Some(incarnation.GetBirthSequence())}})
			}
		}
	}

	b.ResetTimer()
	b.ReportAllocs()

	for b.Loop() {
		// Step 1: extractPreloadNeeds-equivalent — per-order Coverage +
		// aggregate.
		aggregate := NewCoverage()
		for orderIdx, spec := range specs {
			c := buildPerOrderCoverage(spec, orderIdx)

			ops[orderIdx] = WriteOperation{
				Coverage: c,
				Target:   &targets[orderIdx],
			}
			aggregate.Merge(c)
		}
		_ = aggregate

		// Step 2: Build → resolves every attribute cache in parallel.
		build, err := p.Build(aggregate, ops)
		if err != nil {
			b.Fatalf("Build: %v", err)
		}

		// Step 3: applyBits — assign the per-operation coverage bitset.
		if err := build.applyBits(&raftcmdpb.Proposal{}, build.ExecutionPlan.GetAttributes()); err != nil {
			b.Fatal(err)
		}

		build.ReleaseLoaders()
	}
}

func BenchmarkAdmissionCoverage_10Orders_1Posting(b *testing.B) {
	benchmarkPipeline(b, 10, 1, false, false)
}

func BenchmarkAdmissionCoverage_50Orders_2Postings(b *testing.B) {
	benchmarkPipeline(b, 50, 2, false, false)
}

func BenchmarkAdmissionCoverage_100Orders_5Postings(b *testing.B) {
	benchmarkPipeline(b, 100, 5, false, false)
}

func BenchmarkAdmissionCoverageWithIncarnations_10Orders_1Posting(b *testing.B) {
	benchmarkPipeline(b, 10, 1, true, false)
}

func BenchmarkAdmissionCoverageWithIncarnations_50Orders_2Postings(b *testing.B) {
	benchmarkPipeline(b, 50, 2, true, false)
}

func BenchmarkAdmissionCoverageWithIncarnations_100Orders_5Postings(b *testing.B) {
	benchmarkPipeline(b, 100, 5, true, false)
}

func BenchmarkAdmissionCoverageWithColdIncarnations_10Orders_1Posting(b *testing.B) {
	benchmarkPipeline(b, 10, 1, true, true)
}

func BenchmarkAdmissionCoverageWithColdIncarnations_50Orders_2Postings(b *testing.B) {
	benchmarkPipeline(b, 50, 2, true, true)
}
