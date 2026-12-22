// Command batchaggregate stress-tests BucketService.BatchAggregateVolumes
// (EN-1480) against a running Ledger node. It seeds its own ledgers, then
// measures, against the equivalent separate AggregateVolumes calls:
//
//   - latency by item count and filter path (main-store scan, read-index
//     aligned, point lookup);
//   - throughput and server memory under concurrent batch readers;
//   - the impact of batch readers on Apply throughput and latency;
//   - cut consistency while settlements land (a batch must never be skewed);
//   - cancellation: a cancelled batch returns promptly and leaks no goroutine.
//
// Results are printed and written as JSON.
//
//	go run ./tests/stress/batchaggregate -addr 127.0.0.1:38888 -http http://127.0.0.1:39000 -out build/batchaggregate.json
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/pkg/grpcprotocol"
)

const asset = "USD/2"

type config struct {
	addr        string
	httpAddr    string
	serverPID   int
	ledgers     int
	accounts    int
	bigLedgers  int
	bigAccounts int
	settleGroup int
	phase       time.Duration
	out         string
	run         string
	scenarios   string
	consistency string
	latFilters  string
	latItems    string
	drainLimit  time.Duration
}

type bench struct {
	cfg    config
	client servicepb.BucketServiceClient
	small  []string // ledgers with cfg.accounts accounts each
	big    []string // ledgers with cfg.bigAccounts accounts each
	report map[string]any
	// pprof reads /debug/pprof with a timeout, so a stalled diagnostic
	// endpoint fails the run instead of hanging it.
	pprof *http.Client
}

// pprofTimeout bounds one /debug/pprof read.
const pprofTimeout = 10 * time.Second

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", "127.0.0.1:38888", "Ledger gRPC address")
	flag.StringVar(&cfg.httpAddr, "http", "http://127.0.0.1:39000", "Ledger HTTP base URL, for /debug/pprof")
	flag.IntVar(&cfg.serverPID, "pid", 0, "Ledger server PID, to sample its RSS (0: no sampling)")
	flag.IntVar(&cfg.ledgers, "ledgers", 64, "number of regular ledgers")
	flag.IntVar(&cfg.accounts, "accounts", 2000, "accounts per regular ledger")
	flag.IntVar(&cfg.bigLedgers, "big-ledgers", 8, "number of large ledgers")
	flag.IntVar(&cfg.bigAccounts, "big-accounts", 50000, "accounts per large ledger")
	flag.IntVar(&cfg.settleGroup, "settle-group", 8, "ledgers every settlement writes to atomically")
	flag.DurationVar(&cfg.phase, "phase", 10*time.Second, "duration of each timed phase")
	flag.StringVar(&cfg.out, "out", "build/batchaggregate.json", "JSON report path")
	flag.DurationVar(&cfg.drainLimit, "drain-limit", 30*time.Second, "cancel scenario: how long to wait for the server to drain a cancelled batch")
	flag.StringVar(&cfg.run, "run", "", "ledger name prefix; reuse it with the same fixture size after seeding completes (default: a new prefix)")
	flag.StringVar(&cfg.scenarios, "scenarios", "latency,size,concurrency,writes,cancel", "comma-separated scenarios")
	flag.StringVar(&cfg.latFilters, "latency-filters", "point,scan,indexed", "latency scenario: filters to measure")
	flag.StringVar(&cfg.latItems, "latency-items", "1,2,4,8,16,32,64", "latency scenario: item counts to measure")
	flag.StringVar(&cfg.consistency, "consistency", "", "x-consistency for every call: empty (linearizable, the default) or stale")
	flag.Parse()

	if err := runMain(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "batchaggregate:", err)
		os.Exit(1)
	}
}

func runMain(cfg config) error {
	if cfg.run == "" {
		cfg.run = fmt.Sprintf("bagg%d", time.Now().Unix()%100000)
	}
	conn, err := grpc.NewClient(cfg.addr,
		grpcprotocol.ClientOption(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)),
		// Rides out a leader election, as the e2e clients do.
		grpc.WithDefaultServiceConfig(actions.GRPCRetryPolicy),
	)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	b := &bench{
		cfg: cfg, client: servicepb.NewBucketServiceClient(conn), report: map[string]any{},
		pprof: &http.Client{Timeout: pprofTimeout},
	}
	seedCtx := context.Background()
	ctx := seedCtx
	if cfg.consistency != "" {
		// Stale reads skip the ReadIndex barrier, isolating query work.
		ctx = metadata.AppendToOutgoingContext(ctx, "x-consistency", cfg.consistency)
	}
	b.report["config"] = map[string]any{"consistency": cfg.consistency,
		"ledgers": cfg.ledgers, "accounts": cfg.accounts, "bigLedgers": cfg.bigLedgers,
		"bigAccounts": cfg.bigAccounts, "settleGroup": cfg.settleGroup, "phase": cfg.phase.String(), "run": cfg.run,
	}

	if err := b.seed(seedCtx); err != nil {
		return fmt.Errorf("seeding: %w", err)
	}

	for s := range strings.SplitSeq(cfg.scenarios, ",") {
		start := time.Now()
		fmt.Printf("\n== %s\n", s)
		switch s {
		case "latency":
			err = b.latency(ctx)
		case "size":
			err = b.size(ctx)
		case "concurrency":
			err = b.concurrency(ctx)
		case "writes":
			err = b.writes(ctx)
		case "cancel":
			err = b.cancel(ctx)
		default:
			err = fmt.Errorf("unknown scenario %q", s)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
		fmt.Printf("   (%s)\n", time.Since(start).Round(time.Second))
		// Write after every scenario so a later failure keeps earlier results.
		if err := b.writeReport(); err != nil {
			return err
		}
	}

	return nil
}

func (b *bench) writeReport() error {
	data, err := json.MarshalIndent(b.report, "", "  ")
	if err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(b.cfg.out), 0o750); err != nil {
		return fmt.Errorf("creating the report directory: %w", err)
	}

	return os.WriteFile(b.cfg.out, data, 0o600)
}

// ---------------------------------------------------------------- seeding

const seedMarkerKey = "batchaggregate-seed"

func (b *bench) seed(ctx context.Context) error {
	for i := range b.cfg.ledgers {
		b.small = append(b.small, fmt.Sprintf("%s-s%02d", b.cfg.run, i))
	}
	for i := range b.cfg.bigLedgers {
		b.big = append(b.big, fmt.Sprintf("%s-b%02d", b.cfg.run, i))
	}

	all := slices.Concat(b.small, b.big)
	// Older fixtures may have been skewed by the cancellation smoke write.
	marker := fmt.Sprintf("v2:%d:%d:%d:%d:%d", b.cfg.ledgers, b.cfg.accounts, b.cfg.bigLedgers, b.cfg.bigAccounts, len(b.settlementLedgers()))
	reuse, err := b.reuseSeed(ctx, all, marker)
	if err != nil {
		return err
	}
	if reuse {
		fmt.Printf("reusing seeded ledgers %s-*\n", b.cfg.run)

		return nil
	}

	start := time.Now()
	for _, name := range all {
		if _, err := b.client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(name, nil))); err != nil {
			return fmt.Errorf("create %s: %w", name, err)
		}
		if _, err := b.client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateAccountAssetIndexAction(name))); err != nil {
			return fmt.Errorf("asset index %s: %w", name, err)
		}
	}
	for _, name := range all {
		if err := actions.WaitForAccountAssetIndexReady(ctx, b.client, name); err != nil {
			return fmt.Errorf("asset index ready %s: %w", name, err)
		}
	}

	var postings atomic.Int64
	sem := make(chan struct{}, 8)
	var (
		wg       sync.WaitGroup
		firstErr error
		errOnce  sync.Once
	)
	fill := func(name string, accounts int) {
		const chunk = 500
		for lo := 0; lo < accounts; lo += chunk {
			hi := min(lo+chunk, accounts)
			ps := make([]*commonpb.Posting, 0, hi-lo)
			for i := lo; i < hi; i++ {
				ps = append(ps, actions.NewPosting("world", fmt.Sprintf("acct:%07d", i), big.NewInt(int64(i%97+1)), asset))
			}
			sem <- struct{}{}
			wg.Go(func() {
				defer func() { <-sem }()
				if _, err := b.client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateForceTransactionAction(name, ps, nil))); err != nil {
					errOnce.Do(func() { firstErr = fmt.Errorf("seed %s: %w", name, err) })

					return
				}
				postings.Add(int64(len(ps)))
			})
		}
	}
	for _, name := range b.small {
		fill(name, b.cfg.accounts)
	}
	for _, name := range b.big {
		fill(name, b.cfg.bigAccounts)
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	// One settlement so every ledger has a settle:cash account.
	if err := b.settle(ctx, all, 1); err != nil {
		return err
	}
	// Publish completion only after all indexes, postings and the first settlement
	// are ready. Each ledger carries the marker so a missing or recreated ledger
	// cannot pass the reuse check.
	marks := make([]*servicepb.Request, 0, len(all))
	for _, name := range all {
		marks = append(marks, actions.SaveLedgerMetadataAction(name, map[string]string{seedMarkerKey: marker}))
	}
	if _, err := b.client.Apply(ctx, servicepb.UnsignedApplyRequest("", marks...)); err != nil {
		return fmt.Errorf("marking seed complete: %w", err)
	}

	took := time.Since(start)
	fmt.Printf("seeded %d ledgers, %d accounts in %s (%.0f postings/s)\n",
		len(all), postings.Load(), took.Round(time.Second), float64(postings.Load())/took.Seconds())
	b.report["seed"] = map[string]any{"ledgers": len(all), "postings": postings.Load(), "seconds": took.Seconds()}

	return nil
}

// reuseSeed accepts only an empty prefix or a complete fixture of the requested size.
func (b *bench) reuseSeed(ctx context.Context, ledgers []string, marker string) (bool, error) {
	var found int
	var missing string
	for _, name := range ledgers {
		ledger, err := actions.GetLedger(ctx, b.client, name)
		switch {
		case status.Code(err) == codes.NotFound:
			missing = name
		case err != nil:
			return false, fmt.Errorf("checking benchmark ledger %q: %w", name, err)
		case ledger.GetMetadata()[seedMarkerKey].GetStringValue() != marker:
			return false, fmt.Errorf("benchmark ledger %q has no matching seed completion marker; choose a fresh -run prefix", name)
		default:
			found++
		}
	}
	if found > 0 && missing != "" {
		return false, fmt.Errorf("benchmark ledger %q is missing from an existing fixture; choose a fresh -run prefix", missing)
	}

	return found > 0, nil
}

func (b *bench) settlementLedgers() []string {
	return b.small[:min(b.cfg.settleGroup, len(b.small))]
}

// settle credits settle:cash by amount on every ledger in one Apply, so the
// settle:cash balances of those ledgers are equal at any consistent cut.
func (b *bench) settle(ctx context.Context, ledgers []string, amount int64) error {
	reqs := make([]*servicepb.Request, 0, len(ledgers))
	for _, name := range ledgers {
		reqs = append(reqs, actions.CreateForceTransactionAction(name, []*commonpb.Posting{
			actions.NewPosting("world", "settle:cash", big.NewInt(amount), asset),
		}, nil))
	}
	_, err := b.client.Apply(ctx, servicepb.UnsignedApplyRequest("", reqs...))

	return err
}

// ---------------------------------------------------------------- filters

type filterKind string

const (
	filterPoint   filterKind = "point"   // one account, main store
	filterScan    filterKind = "scan"    // every acct:* account, main store
	filterIndexed filterKind = "indexed" // acct:* AND has USD/2, aligned read index
)

func filterFor(kind filterKind) *commonpb.QueryFilter {
	switch kind {
	case filterPoint:
		return actions.AddressExactFilter("settle:cash")
	case filterScan:
		return actions.AddressPrefixFilter("acct:")
	case filterIndexed:
		return actions.AndFilter(
			actions.AddressPrefixFilter("acct:"),
			&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_AccountHasAsset{
				AccountHasAsset: &commonpb.AccountHasAssetCondition{AssetBase: "USD", Precision: 2},
			}},
		)
	}
	panic("unknown filter kind " + string(kind))
}

func itemsFor(ledgers []string, kind filterKind) []*servicepb.AggregateVolumesItem {
	items := make([]*servicepb.AggregateVolumesItem, 0, len(ledgers))
	for _, name := range ledgers {
		items = append(items, &servicepb.AggregateVolumesItem{Ledger: name, Filter: filterFor(kind), CollapseColors: true})
	}

	return items
}

// ---------------------------------------------------------------- read modes

type mode string

const (
	modeBatch      mode = "batch"      // one BatchAggregateVolumes call
	modeSequential mode = "sequential" // N AggregateVolumes calls, one after another
	modeParallel   mode = "parallel"   // N AggregateVolumes calls at once
)

// read evaluates items in the given mode and returns one balance per item
// and, for a batch, the log sequence.
func (b *bench) read(ctx context.Context, m mode, items []*servicepb.AggregateVolumesItem) ([]*big.Int, uint64, error) {
	switch m {
	case modeBatch:
		resp, err := b.client.BatchAggregateVolumes(ctx, &servicepb.BatchAggregateVolumesRequest{Items: items})
		if err != nil {
			return nil, 0, err
		}
		out := make([]*big.Int, len(resp.GetResults()))
		for i, r := range resp.GetResults() {
			out[i] = balance(r)
		}

		return out, resp.GetLogSequence(), nil
	case modeSequential:
		out := make([]*big.Int, len(items))
		for i, it := range items {
			r, err := b.client.AggregateVolumes(ctx, single(it))
			if err != nil {
				return nil, 0, err
			}
			out[i] = balance(r)
		}

		return out, 0, nil
	case modeParallel:
		out := make([]*big.Int, len(items))
		errs := make([]error, len(items))
		var wg sync.WaitGroup
		for i, it := range items {
			wg.Go(func() {
				r, err := b.client.AggregateVolumes(ctx, single(it))
				if err != nil {
					errs[i] = err

					return
				}
				out[i] = balance(r)
			})
		}
		wg.Wait()

		return out, 0, errors.Join(errs...)
	}

	return nil, 0, fmt.Errorf("unknown mode %q", m)
}

func single(it *servicepb.AggregateVolumesItem) *servicepb.AggregateVolumesRequest {
	return &servicepb.AggregateVolumesRequest{
		Ledger: it.GetLedger(), Filter: it.GetFilter(), CollapseColors: it.GetCollapseColors(),
	}
}

func balance(r *commonpb.AggregateResult) *big.Int {
	total := new(big.Int)
	for _, v := range r.GetVolumes() {
		in, _ := new(big.Int).SetString(v.GetInput().DecimalString(), 10)
		out, _ := new(big.Int).SetString(v.GetOutput().DecimalString(), 10)
		if in != nil && out != nil {
			total.Add(total, in.Sub(in, out))
		}
	}

	return total
}

// ---------------------------------------------------------------- stats

type stats struct {
	N    int     `json:"n"`
	P50  float64 `json:"p50Ms"`
	P95  float64 `json:"p95Ms"`
	P99  float64 `json:"p99Ms"`
	Max  float64 `json:"maxMs"`
	Mean float64 `json:"meanMs"`
}

func summarize(d []time.Duration) stats {
	if len(d) == 0 {
		return stats{}
	}
	slices.Sort(d)
	q := func(p float64) float64 { return ms(d[min(len(d)-1, int(p*float64(len(d))))]) }
	var sum time.Duration
	for _, x := range d {
		sum += x
	}

	return stats{N: len(d), P50: q(0.50), P95: q(0.95), P99: q(0.99), Max: ms(d[len(d)-1]), Mean: ms(sum / time.Duration(len(d)))}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// measure runs fn until it has run at least minN times and for at least
// minDur, capped at maxN runs.
func measure(minN, maxN int, minDur time.Duration, fn func() error) ([]time.Duration, error) {
	var out []time.Duration
	start := time.Now()
	for len(out) < maxN && (len(out) < minN || time.Since(start) < minDur) {
		t := time.Now()
		if err := fn(); err != nil {
			return nil, err
		}
		out = append(out, time.Since(t))
	}

	return out, nil
}

// ---------------------------------------------------------------- scenarios

// latency: one reader, idle server, item count 1..64 on regular ledgers.
func (b *bench) latency(ctx context.Context) error {
	var ks []int
	for f := range strings.SplitSeq(b.cfg.latItems, ",") {
		k, err := strconv.Atoi(f)
		if err != nil {
			return fmt.Errorf("-latency-items: %w", err)
		}
		ks = append(ks, k)
	}
	var rows []map[string]any
	for f := range strings.SplitSeq(b.cfg.latFilters, ",") {
		kind := filterKind(f)
		for _, k := range ks {
			if k > len(b.small) {
				continue
			}
			items := itemsFor(b.small[:k], kind)
			for _, m := range []mode{modeBatch, modeSequential, modeParallel} {
				// Warm up once so the first call's connection and cache costs
				// do not land in the sample.
				if _, _, err := b.read(ctx, m, items); err != nil {
					return err
				}
				d, err := measure(20, 400, 2*time.Second, func() error {
					_, _, err := b.read(ctx, m, items)

					return err
				})
				if err != nil {
					return err
				}
				s := summarize(d)
				fmt.Printf("%-8s k=%-2d %-10s p50=%7.2fms p95=%7.2fms p99=%7.2fms n=%d\n", kind, k, m, s.P50, s.P95, s.P99, s.N)
				rows = append(rows, map[string]any{"filter": kind, "items": k, "mode": m, "stats": s})
			}
		}
	}
	b.report["latency"] = rows

	return nil
}

// size: large ledgers, how a batch's wall time grows with the data it scans.
func (b *bench) size(ctx context.Context) error {
	var rows []map[string]any
	for _, kind := range []filterKind{filterScan, filterIndexed} {
		for _, k := range slices.Compact([]int{1, min(4, len(b.big)), len(b.big)}) {
			items := itemsFor(b.big[:k], kind)
			for _, m := range []mode{modeBatch, modeSequential, modeParallel} {
				if _, _, err := b.read(ctx, m, items); err != nil {
					return err
				}
				d, err := measure(5, 50, 3*time.Second, func() error {
					_, _, err := b.read(ctx, m, items)

					return err
				})
				if err != nil {
					return err
				}
				s := summarize(d)
				accounts := k * b.cfg.bigAccounts
				fmt.Printf("%-8s k=%d (%d accounts) %-10s p50=%8.1fms p99=%8.1fms (%.0f accounts/s at p50)\n",
					kind, k, accounts, m, s.P50, s.P99, float64(accounts)/(s.P50/1000))
				rows = append(rows, map[string]any{"filter": kind, "items": k, "accounts": accounts, "mode": m, "stats": s})
			}
		}
	}
	b.report["size"] = rows

	return nil
}

// concurrency: C readers in a closed loop, 16 scan items each, no writes.
func (b *bench) concurrency(ctx context.Context) error {
	items := itemsFor(b.small[:min(16, len(b.small))], filterScan)
	var rows []map[string]any
	for _, c := range []int{1, 4, 16, 64} {
		for _, m := range []mode{modeBatch, modeParallel} {
			res := b.closedLoop(ctx, c, b.cfg.phase, func(ctx context.Context) error {
				_, _, err := b.read(ctx, m, items)

				return err
			})
			if res.err != nil {
				return res.err
			}
			s := summarize(res.lat)
			rate := float64(len(res.lat)) / b.cfg.phase.Seconds()
			fmt.Printf("readers=%-2d %-9s %7.1f reads/s (%6.0f items/s) p50=%7.2fms p99=%8.2fms rss=%dMB\n",
				c, m, rate, rate*float64(len(items)), s.P50, s.P99, res.peakRSSMB)
			rows = append(rows, map[string]any{"readers": c, "mode": m, "items": len(items),
				"readsPerSec": rate, "itemsPerSec": rate * float64(len(items)), "stats": s, "peakRssMB": res.peakRSSMB})
		}
	}
	b.report["concurrency"] = rows

	return nil
}

// writes: Apply throughput and latency alone, then with batch readers, then
// with the same reads as separate parallel calls. Each settlement writes to
// settle-group ledgers atomically; every reader's items include those
// ledgers' settle:cash, so a skewed cut is detectable.
func (b *bench) writes(ctx context.Context) error {
	group := b.settlementLedgers()
	// The settlement accounts plus as many scans, so a read is long enough to
	// straddle writes and short enough to sample consistency many times.
	readItems := slices.Concat(itemsFor(group, filterPoint), itemsFor(b.small[len(group):min(2*len(group), len(b.small))], filterScan))
	const writers, readers = 8, 4

	type phase struct {
		name string
		mode mode
	}
	var rows []map[string]any
	for _, p := range []phase{{"writes only", ""}, {"writes + batch readers", modeBatch}, {"writes + separate readers", modeParallel}} {
		pctx, cancel := context.WithTimeout(ctx, b.cfg.phase)
		var (
			wg                       sync.WaitGroup
			readMu                   sync.Mutex
			readLat                  []time.Duration
			reads, skewed, regressed int
			readErr                  error
		)
		if p.mode != "" {
			for range readers {
				wg.Go(func() {
					var lastSeq uint64
					for pctx.Err() == nil {
						t := time.Now()
						vals, seq, err := b.read(pctx, p.mode, readItems)
						if err != nil {
							if !phaseEnded(pctx, err) {
								readMu.Lock()
								readErr = err
								readMu.Unlock()
							}

							return
						}
						d := time.Since(t)
						isSkewed := false
						for _, v := range vals[1:len(group)] {
							if v.Cmp(vals[0]) != 0 {
								isSkewed = true
							}
						}
						readMu.Lock()
						readLat = append(readLat, d)
						reads++
						if isSkewed {
							skewed++
						}
						if p.mode == modeBatch && seq < lastSeq {
							regressed++
						}
						readMu.Unlock()
						lastSeq = seq
					}
				})
			}
		}
		res := b.closedLoop(ctx, writers, b.cfg.phase, func(ctx context.Context) error { return b.settle(ctx, group, 1) })
		cancel()
		wg.Wait()
		if res.err != nil {
			return fmt.Errorf("%s: writes: %w", p.name, res.err)
		}
		if readErr != nil {
			return fmt.Errorf("%s: reads: %w", p.name, readErr)
		}
		ws := summarize(res.lat)
		rs := summarize(readLat)
		wrate := float64(len(res.lat)) / b.cfg.phase.Seconds()
		fmt.Printf("%-26s writes %6.1f/s p50=%6.2fms p99=%7.2fms | reads %5d p50=%7.2fms p99=%7.2fms skewed=%d seqRegressions=%d rss=%dMB\n",
			p.name, wrate, ws.P50, ws.P99, reads, rs.P50, rs.P99, skewed, regressed, res.peakRSSMB)
		rows = append(rows, map[string]any{"phase": p.name, "writesPerSec": wrate, "writeStats": ws,
			"reads": reads, "readStats": rs, "readItems": len(readItems), "skewedReads": skewed,
			"seqRegressions": regressed, "peakRssMB": res.peakRSSMB})
	}
	b.report["writes"] = rows

	return nil
}

// cancel: a batch whose client deadline expires mid-way. The client returns
// at its deadline whatever the server does, so the server-side drain is read
// from /debug/pprof: the time until no BatchAggregateVolumes handler is still
// running. A drain observation that reaches the limit is inconclusive: no
// handler count was obtained at that point.
func (b *bench) cancel(ctx context.Context) error {
	items := make([]*servicepb.AggregateVolumesItem, 0, 64)
	for i := range 64 {
		items = append(items, itemsFor(b.big[i%len(b.big):i%len(b.big)+1], filterScan)...)
	}
	full, _, err := b.timeOne(ctx, items)
	if err != nil {
		return err
	}
	before, err := b.goroutines(ctx)
	if err != nil {
		return err
	}

	const attempts = 40
	var (
		codesSeen         = map[string]int{}
		drains            []time.Duration
		unconfirmedDrains int
	)
	for i := range attempts {
		deadline := full * time.Duration(1+i%9) / 10 // 10%..90% of a full batch
		cctx, cancel := context.WithTimeout(ctx, deadline)
		_, err := b.client.BatchAggregateVolumes(cctx, &servicepb.BatchAggregateVolumesRequest{Items: items})
		cancel()
		codesSeen[status.Code(err).String()]++
		drain, drained, err := b.waitDrain(ctx)
		if err != nil {
			return err
		}
		if !drained {
			unconfirmedDrains++

			continue
		}
		drains = append(drains, drain)
	}

	after, err := b.goroutines(ctx)
	if err != nil {
		return err
	}
	// A full batch and a write still work afterwards.
	if _, _, err := b.timeOne(ctx, items); err != nil {
		return fmt.Errorf("batch after cancellations: %w", err)
	}
	if err := b.settle(ctx, b.settlementLedgers(), 1); err != nil {
		return fmt.Errorf("write after cancellations: %w", err)
	}
	ds := summarize(drains)
	perItem := ms(full) / float64(len(items))
	fmt.Printf("full batch %s (%d items, %.1fms/item); %d cancelled attempts: codes=%v; server drain after client deadline p50=%.1fms p99=%.1fms max=%.1fms over %d confirmed drains, %d not confirmed drained within %s; goroutines %d -> %d\n",
		full.Round(time.Millisecond), len(items), perItem, attempts, codesSeen, ds.P50, ds.P99, ds.Max, ds.N, unconfirmedDrains, b.cfg.drainLimit, before, after)
	b.report["cancel"] = map[string]any{"fullBatchMs": ms(full), "items": len(items), "msPerItem": perItem, "attempts": attempts,
		"codes": codesSeen, "serverDrain": ds, "unconfirmedDrains": unconfirmedDrains, "drainLimitMs": ms(b.cfg.drainLimit),
		"goroutinesBefore": before, "goroutinesAfter": after}

	return nil
}

func (b *bench) timeOne(ctx context.Context, items []*servicepb.AggregateVolumesItem) (time.Duration, uint64, error) {
	t := time.Now()
	_, seq, err := b.read(ctx, modeBatch, items)

	return time.Since(t), seq, err
}

// ---------------------------------------------------------------- helpers

type loopResult struct {
	lat       []time.Duration
	err       error
	peakRSSMB int
}

// closedLoop runs fn from n workers until d elapses or ctx ends, sampling the
// server's RSS meanwhile.
func (b *bench) closedLoop(ctx context.Context, n int, d time.Duration, fn func(context.Context) error) loopResult {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	var (
		mu   sync.Mutex
		res  loopResult
		wg   sync.WaitGroup
		peak atomic.Int64
	)
	stopRSS := b.sampleRSS(&peak)
	for range n {
		wg.Go(func() {
			for ctx.Err() == nil {
				t := time.Now()
				err := fn(ctx)
				if err != nil {
					if phaseEnded(ctx, err) {
						return
					}
					mu.Lock()
					res.err = err
					mu.Unlock()
					cancel()

					return
				}
				dt := time.Since(t)
				mu.Lock()
				res.lat = append(res.lat, dt)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	stopRSS()
	res.peakRSSMB = int(peak.Load() / 1024)

	return res
}

// phaseEnded reports whether err is the end of the phase rather than a
// failure: the gRPC client can report the phase deadline a moment before the
// context itself is marked done. No call carries a deadline of its own here.
func phaseEnded(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return true
	}
	// The server enforces the propagated deadline on its own clock and may
	// report it under another code (Apply answers Unavailable).
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Canceled, codes.Unavailable:
		deadline, ok := ctx.Deadline()

		return ok && time.Until(deadline) <= 250*time.Millisecond
	default:
		return false
	}
}

// sampleRSS records the server's peak RSS in KiB until the returned stop runs.
func (b *bench) sampleRSS(peak *atomic.Int64) func() {
	if b.cfg.serverPID == 0 {
		return func() {}
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		t := time.NewTicker(200 * time.Millisecond)
		defer t.Stop()
		for {
			// A fixed binary; the only variable argument is the integer PID flag.
			out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(b.cfg.serverPID)).Output() //nolint:gosec // G204: see above
			if err == nil {
				if kb, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); err == nil && kb > peak.Load() {
					peak.Store(kb)
				}
			}
			select {
			case <-done:
				return
			case <-t.C:
			}
		}
	})

	return func() { close(done); wg.Wait() }
}

// waitDrain polls /debug/pprof until no BatchAggregateVolumes handler runs and
// returns how long that took. drained is true only when a successful read saw
// zero handlers: when the drain limit expires first, even during a read, the
// call returns drained=false and the elapsed time is not a drain sample.
func (b *bench) waitDrain(ctx context.Context) (time.Duration, bool, error) {
	start := time.Now()
	drainCtx, stop := context.WithTimeout(ctx, b.cfg.drainLimit)
	defer stop()
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for {
		n, err := b.inFlight(drainCtx)
		switch {
		case err == nil && n == 0:
			return time.Since(start), true, nil
		case ctx.Err() != nil:
			return 0, false, ctx.Err()
		case drainCtx.Err() != nil:
			return time.Since(start), false, nil
		case err != nil:
			return 0, false, err
		}
		// Reset after a nonzero observation so a slow profile read does not
		// cause an immediate second full profile request.
		poll.Reset(100 * time.Millisecond)
		select {
		case <-poll.C:
		case <-drainCtx.Done():
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}

			return time.Since(start), false, nil
		}
	}
}

// goroutines reads the server's goroutine count from /debug/pprof.
func (b *bench) goroutines(ctx context.Context) (int, error) {
	body, err := b.pprofGoroutines(ctx)
	if err != nil {
		return 0, err
	}
	// "goroutine profile: total 123"
	line, _, _ := strings.Cut(body, "\n")
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return 0, fmt.Errorf("pprof: unexpected header %q", line)
	}

	return strconv.Atoi(fields[len(fields)-1])
}

// inFlight counts the server goroutines running a BatchAggregateVolumes
// handler, from the grouped /debug/pprof goroutine profile.
func (b *bench) inFlight(ctx context.Context) (int, error) {
	body, err := b.pprofGoroutines(ctx)
	if err != nil {
		return 0, err
	}

	return countHandlers(body)
}

// countHandlers counts the goroutines running a BatchAggregateVolumes handler
// in a grouped goroutine profile (debug=1): a "goroutine profile: total N"
// header line, then groups separated by blank lines, each opening with
// "<count> @ <pcs>". The header shares its block with the first group, so it
// is cut off before splitting. A matching group without a count fails the
// read rather than being skipped, which would undercount and fake a drain.
func countHandlers(profile string) (int, error) {
	header, groups, _ := strings.Cut(profile, "\n")
	if !strings.HasPrefix(header, "goroutine profile:") {
		return 0, fmt.Errorf("pprof: unexpected header %q", header)
	}
	total := 0
	for group := range strings.SplitSeq(groups, "\n\n") {
		if !strings.Contains(group, "BatchAggregateVolumes") {
			continue
		}
		count, _, _ := strings.Cut(strings.TrimSpace(group), " ")
		n, err := strconv.Atoi(count)
		if err != nil {
			line, _, _ := strings.Cut(strings.TrimSpace(group), "\n")

			return 0, fmt.Errorf("pprof: goroutine group without a count: %q", line)
		}
		total += n
	}

	return total, nil
}

func (b *bench) pprofGoroutines(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.cfg.httpAddr+"/debug/pprof/goroutine?debug=1", nil)
	if err != nil {
		return "", err
	}
	resp, err := b.pprof.Do(req)
	if err != nil {
		return "", fmt.Errorf("pprof: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("pprof: %s", resp.Status)
	}
	data, err := io.ReadAll(resp.Body)

	return string(data), err
}
