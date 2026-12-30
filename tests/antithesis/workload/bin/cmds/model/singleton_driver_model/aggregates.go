package main

import (
	"context"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/holiman/uint256"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// runAggregateQuery issues a linearizable AggregateVolumes, live or at a query
// checkpoint, over a filter (or the whole ledger) and checks the per-bucket
// sums against the model's candidate bases. A bucket is one (asset, color); the request may
// collapse colors into the uncolored bucket and merge an asset's precisions
// under the highest one seen, and the model folds the same way. Grouping by
// prefix stays off.
func runAggregateQuery(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	c.mu.Lock()
	checkpoint, state := c.pickReadCheckpoint(src)
	c.mu.Unlock()
	ledger, absent := pickLedgerReadTarget(src, c.ledgerNamesSnapshot(), 2)

	var filter *commonpb.QueryFilter
	switch {
	case oneIn(src, 3):
		filter = genAccountFilterIndexed(src, sampleFieldSeeds(state.Ledger(ledger), commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS), 0)
	case oneIn(src, 2):
		filter = genAccountFilterFree(src, 0)
	}
	filter = rollFilterShape(src, filter)
	refused := classifyRejectedFilter(filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)

	needed := map[string]struct{}{}
	neededIndexCanonicals(filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, needed)

	opts := aggOptions{
		collapseColors:  oneIn(src, 3),
		useMaxPrecision: oneIn(src, 4),
		groupByPrefixes: genGroupPrefixes(src),
	}

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	// A linearizable read is served at a fixed Raft horizon at or past every
	// bulk whose response this driver has observed (EN-1946), so the fold stays
	// representable by a candidate base.
	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	res, err := client.AggregateVolumes(readCtx, &servicepb.AggregateVolumesRequest{
		Ledger:          ledger,
		Filter:          filter,
		CollapseColors:  opts.collapseColors,
		UseMaxPrecision: opts.useMaxPrecision,
		GroupByPrefixes: opts.groupByPrefixes,
		CheckpointId:    checkpoint,
	})

	// High-water at the read's response: only bulks dispatched by now could be
	// reflected in what the server returned.
	at := readAt{maxTicket: c.ticketSeq.Load(), checkpoint: checkpoint}

	if err != nil {
		if internal.IsTransient(err) && !isIndexNotReady(err) || isShutdownError(err) || c.checkpointAbsent(at, err) {
			return
		}

		if status.Code(err) == codes.NotFound {
			if absent {
				// Coverage: an aggregate over a ledger outside the fleet must
				// resolve NotFound rather than sum an empty ledger.
				assert.Reachable("singleton_driver_model: aggregate on an absent ledger returned NotFound", internal.Details{"ledger": ledger})

				return
			}

			c.validateLedgerNotFound(at, ledger, "AggregateVolumes")

			return
		}

		if c.handleRejectedFilterError(at, refused, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, ledger, filter, err) {
			return
		}

		if len(needed) > 0 {
			c.validateAggregate(at, ledger, filter, opts, needed, nil, err)

			return
		}

		assert.Unreachable("singleton_driver_model: AggregateVolumes returned unexpected error", internal.Details{
			"ledger":     ledger,
			"absent":     absent,
			"filter":     describeFilter(filter),
			"checkpoint": checkpoint,
			"error":      err.Error(),
		})

		return
	}

	if absent {
		assert.Unreachable("singleton_driver_model: aggregate served a ledger outside the fleet", internal.Details{"ledger": ledger})

		return
	}

	if assertRefusedFilterServedNothing(refused, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, ledger, filter, len(res.GetVolumes())) {
		return
	}

	c.validateAggregate(at, ledger, filter, opts, needed, res, nil)
}

// genGroupPrefixes rolls the account prefixes an aggregate groups by, with
// nominal weight 1/4: one to three entries drawn from the address pool, mixed
// with a prefix no account carries (an empty group), a broad prefix overlapping
// the pool's ("", "t-", or a pool name without its ":"), and a repeat of an
// earlier entry, so first-match assignment is exercised across entries.
func genGroupPrefixes(src *generation.Source) []string {
	if !oneIn(src, 4) {
		return nil
	}

	n := int(generation.Choice(src, []uint8{1, 2, 3}))
	out := make([]string, 0, n)

	for range n {
		roll := src.Uint64Range(0, 3)

		switch {
		case roll == 0 && len(out) > 0:
			out = append(out, generation.Choice(src, out))
		case roll == 1:
			out = append(out, "no-such-prefix:")
		case roll == 2:
			out = append(out, generation.Choice(src, []string{"", "t-", poolName(src)}))
		default:
			out = append(out, poolName(src)+":")
		}
	}

	return out
}

// aggOptions are the result-stage options an aggregate request may set. A
// non-empty groupByPrefixes moves every total into per-prefix groups, in the
// order the request listed them.
type aggOptions struct {
	collapseColors  bool
	useMaxPrecision bool
	groupByPrefixes []string
}

// entryOf returns the index of the group_by_prefixes entry that claims addr:
// the first entry addr starts with. A later entry repeating or overlapping it
// claims nothing of addr. An account matching none is left out of the result.
func (o aggOptions) entryOf(addr string) (int, bool) {
	for i, prefix := range o.groupByPrefixes {
		if strings.HasPrefix(addr, prefix) {
			return i, true
		}
	}

	return 0, false
}

// aggPair is one bucket's summed volumes.
type aggPair struct{ in, out uint256.Int }

func addAgg(sums map[assetColor]*aggPair, key assetColor, in, out *uint256.Int) {
	p := sums[key]
	if p == nil {
		p = &aggPair{}
		sums[key] = p
	}

	p.in.Add(&p.in, in)
	p.out.Add(&p.out, out)
}

// modelAggregate folds the volume cells of every filter-matching account into
// per-(asset, color) sums the way the server's result stage does: precisions
// of one base merged under the highest seen with lower amounts rescaled, then
// colors summed into the uncolored bucket, each when asked. Stored zero cells
// contribute buckets too: zero postings create volume cells, and draining
// a cell retains its cumulative input and output.
func modelAggregate(ls oracle.LedgerState, filter *commonpb.QueryFilter, opts aggOptions) map[assetColor]*aggPair {
	return aggregateFold(ls, filter, opts, nil)
}

// modelAggregateGroups is the per-prefix prediction: one group per request
// entry, in request order, each folding the accounts that entry claims. An
// entry claiming no account still gets its (empty) group.
func modelAggregateGroups(ls oracle.LedgerState, filter *commonpb.QueryFilter, opts aggOptions) []aggGroup {
	groups := make([]aggGroup, 0, len(opts.groupByPrefixes))

	for i, prefix := range opts.groupByPrefixes {
		sums := aggregateFold(ls, filter, opts, func(addr string) bool {
			claimed, ok := opts.entryOf(addr)

			return ok && claimed == i
		})
		groups = append(groups, aggGroup{prefix: prefix, sums: sums})
	}

	return groups
}

// aggGroup is one prefix's totals.
type aggGroup struct {
	prefix string
	sums   map[assetColor]*aggPair
}

// aggregateFold sums the volume cells of the accounts filter selects and keep
// admits. A nil keep admits every matching account.
func aggregateFold(ls oracle.LedgerState, filter *commonpb.QueryFilter, opts aggOptions, keep func(addr string) bool) map[assetColor]*aggPair {
	sums := map[assetColor]*aggPair{}

	for k, vp := range ls.Volumes().All() {
		if filter != nil && !matchAccountFilter(ls, filter, k.Address) {
			continue
		}

		if keep != nil && !keep(k.Address) {
			continue
		}

		addAgg(sums, assetColor{Asset: k.Asset, Color: k.Color}, &vp.Input, &vp.Output)
	}

	if opts.useMaxPrecision {
		sums = mergePrecisions(sums)
	}

	if opts.collapseColors {
		collapsed := map[assetColor]*aggPair{}
		for key, p := range sums {
			addAgg(collapsed, assetColor{Asset: key.Asset}, &p.in, &p.out)
		}

		sums = collapsed
	}

	return sums
}

// mergePrecisions re-keys every bucket of a base under the base's highest
// precision, scaling lower-precision amounts by the power of ten between.
func mergePrecisions(sums map[assetColor]*aggPair) map[assetColor]*aggPair {
	maxPrecision := map[string]uint8{}
	for key := range sums {
		base, precision := splitAsset(key.Asset)
		maxPrecision[base] = max(maxPrecision[base], precision)
	}

	merged := map[assetColor]*aggPair{}
	for key, p := range sums {
		base, precision := splitAsset(key.Asset)
		target := maxPrecision[base]
		factor := uint256.NewInt(1)
		for range target - precision {
			factor.Mul(factor, uint256.NewInt(10))
		}

		var in, out uint256.Int
		in.Mul(&p.in, factor)
		out.Mul(&p.out, factor)
		addAgg(merged, assetColor{Asset: formatAsset(base, target), Color: key.Color}, &in, &out)
	}

	return merged
}

// splitAsset reads the server's asset convention: "BASE/N" carries precision
// N, a bare base has precision 0.
func splitAsset(asset string) (base string, precision uint8) {
	if before, after, ok := strings.CutLast(asset, "/"); ok {
		n, err := strconv.ParseUint(after, 10, 8)
		if err == nil {
			return before, uint8(n)
		}
	}

	return asset, 0
}

func formatAsset(base string, precision uint8) string {
	if precision == 0 {
		return base
	}

	return base + "/" + strconv.FormatUint(uint64(precision), 10)
}

// serverAggregate decodes an AggregateResult into per-(asset, color) sums. Every
// bucket the server sent is kept, zero totals included: a bucket it invented is
// a divergence even when its amounts are zero. ok is false when a
// bucket repeats, which the result's one-entry-per-bucket contract forbids.
func serverAggregate(res *commonpb.AggregateResult) (out map[assetColor]*aggPair, ok bool) {
	out = map[assetColor]*aggPair{}

	for _, av := range res.GetVolumes() {
		key := assetColor{Asset: av.GetAsset(), Color: av.GetColor()}
		if _, dup := out[key]; dup {
			return nil, false
		}

		p := &aggPair{}
		wrapUint256(av.GetInput(), &p.in)
		wrapUint256(av.GetOutput(), &p.out)
		out[key] = p
	}

	return out, true
}

// wrapUint256 reduces an exact server total modulo 2^256, matching the
// model's wrapping uint256 sums.
func wrapUint256(total *commonpb.BigUint, dst *uint256.Int) {
	_ = dst.SetFromBig(new(big.Int).SetBytes(total.GetMagnitude())) // the overflow flag is the intended truncation
}

// serverAggregateGroups decodes the grouped arm of a result, preserving the
// order the server listed the prefixes in. ok is false when a group repeats a
// bucket.
func serverAggregateGroups(res *commonpb.AggregateResult) (out []aggGroup, ok bool) {
	for _, g := range res.GetGroups() {
		sums, decoded := serverAggregate(&commonpb.AggregateResult{Volumes: g.GetVolumes()})
		if !decoded {
			return nil, false
		}

		out = append(out, aggGroup{prefix: g.GetPrefix(), sums: sums})
	}

	return out, true
}

// aggGroupsEqual compares two grouped folds prefix for prefix, in order: the
// server emits one group per requested prefix, in request order.
func aggGroupsEqual(a, b []aggGroup) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		if a[i].prefix != b[i].prefix || !aggEqual(a[i].sums, b[i].sums) {
			return false
		}
	}

	return true
}

func renderAggGroups(groups []aggGroup) string {
	parts := make([]string, 0, len(groups))
	for _, g := range groups {
		parts = append(parts, g.prefix+"{"+renderAgg(g.sums)+"}")
	}

	return strings.Join(parts, " ")
}

func aggEqual(a, b map[assetColor]*aggPair) bool {
	if len(a) != len(b) {
		return false
	}

	for key, pa := range a {
		pb, ok := b[key]
		if !ok || pa.in.Cmp(&pb.in) != 0 || pa.out.Cmp(&pb.out) != 0 {
			return false
		}
	}

	return true
}

func renderAgg(m map[assetColor]*aggPair) string {
	keys := make([]assetColor, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })

	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=in:%s,out:%s", k.String(), m[k].in.Dec(), m[k].out.Dec()))
	}

	return strings.Join(parts, " ")
}

// validateAggregate checks the aggregate against the model: legal iff some
// candidate base holds every index the filter reads and its fold under the
// request's options equals the server's, bucket for bucket — or, when an index
// is not ready on that base, iff the server refused the read.
func (c *Checker) validateAggregate(at readAt, ledger string, filter *commonpb.QueryFilter, opts aggOptions, needed map[string]struct{}, res *commonpb.AggregateResult, err error) {
	errKind, classified := classifyIndexedQueryError(err)
	if !classified {
		assert.Unreachable("singleton_driver_model: aggregate returned unexpected error", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"error":  err.Error(),
		})

		return
	}

	grouped := len(opts.groupByPrefixes) > 0

	var (
		serverFlat   map[assetColor]*aggPair
		serverGroups []aggGroup
	)

	if errKind == indexedErrNone {
		// The two arms are exclusive: grouping moves every total into groups.
		if grouped && len(res.GetVolumes()) != 0 || !grouped && len(res.GetGroups()) != 0 {
			assert.Unreachable("singleton_driver_model: aggregate result mixes grouped and flat volumes", internal.Details{
				"ledger":   ledger,
				"prefixes": strings.Join(opts.groupByPrefixes, ","),
				"volumes":  len(res.GetVolumes()),
				"groups":   len(res.GetGroups()),
			})

			return
		}

		var decoded bool
		if grouped {
			serverGroups, decoded = serverAggregateGroups(res)
		} else {
			serverFlat, decoded = serverAggregate(res)
		}

		if !decoded {
			assert.Unreachable("singleton_driver_model: aggregate result repeats a bucket", internal.Details{
				"ledger": ledger,
				"filter": describeFilter(filter),
			})

			return
		}
	}

	rejectedIndex := rejectedIndexLabel(err)
	matched := c.matchesReadRows(at, "AGG", len(serverFlat)+len(serverGroups), func(base oracle.GlobalState) bool {
		return indexedQueryOutcomeLegal(base.Ledger(ledger), commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, filter, needed, errKind, rejectedIndex, func(ls oracle.LedgerState) bool {
			if grouped {
				return aggGroupsEqual(modelAggregateGroups(ls, filter, opts), serverGroups)
			}

			return aggEqual(modelAggregate(ls, filter, opts), serverFlat)
		})
	})

	if matched {
		switch {
		case errKind != indexedErrNone:
			// Coverage: an aggregate refused while an index it reads is not ready.
			assert.Reachable("singleton_driver_model: aggregate gated on a missing index", internal.Details{"ledger": ledger})
		case grouped:
			// Coverage: a prefix-grouped aggregate matched a candidate base.
			assert.Reachable("singleton_driver_model: grouped aggregate volumes validated", internal.Details{"ledger": ledger})
		default:
			// Coverage: an aggregate answered and matched a candidate base.
			assert.Reachable("singleton_driver_model: aggregate volumes validated", internal.Details{"ledger": ledger})
		}

		return
	}

	c.mu.Lock()
	committed := c.modelState.Ledger(ledger)
	c.mu.Unlock()

	details := internal.Details{
		"ledger":          ledger,
		"filter":          describeFilter(filter),
		"collapseColors":  opts.collapseColors,
		"useMaxPrecision": opts.useMaxPrecision,
		"prefixes":        strings.Join(opts.groupByPrefixes, ","),
	}
	if err != nil {
		details["error"] = err.Error()
	}

	if grouped {
		details["server"], details["model"] = renderAggGroups(serverGroups), renderAggGroups(modelAggregateGroups(committed, filter, opts))
	} else {
		details["server"], details["model"] = renderAgg(serverFlat), renderAgg(modelAggregate(committed, filter, opts))
	}

	assert.Unreachable("singleton_driver_model: aggregate volumes outside model", details)
}
