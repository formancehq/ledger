package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// The two prepared-query reads: ListPreparedQueries over the registry, and
// ExecutePreparedQuery over a stored definition.
//
// Both validate against candidate bases, and both read the DEFINITION from the
// base rather than from a driver-side copy. That is the whole trick: a
// concurrent update rewrites the filter, a concurrent delete removes it, and
// each candidate base carries its own answer — so a page computed under the
// base whose registry the server actually served is accepted, and one that
// matches no base is a finding.

// --- ListPreparedQueries -------------------------------------------------

// runListPreparedQueries reads a ledger's whole registry and checks it against
// the model. The RPC has no pagination and no ordering contract, so the check
// is a set comparison on (name, target, filter).
func runListPreparedQueries(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	ledger, _ := pickLedgerReadTarget(src, c.liveLedgerNamesSnapshot(), 0)

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()

	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	responseFrontier := c.beginResponseFrontier()
	resp, err := client.ListPreparedQueries(readCtx, &servicepb.ListPreparedQueriesRequest{Ledger: ledger})
	maxTicket := responseFrontier()

	if err != nil {
		if internal.IsTransient(err) || isShutdownError(err) {
			return
		}
		if status.Code(err) == codes.NotFound {
			c.validateLedgerNotFound(readAt{maxTicket: maxTicket}, ledger, "ListPreparedQueries")

			return
		}

		assert.Unreachable("singleton_driver_model: ListPreparedQueries returned unexpected error", internal.Details{
			"ledger": ledger,
			"error":  err.Error(),
		})

		return
	}

	c.validateListPreparedQueries(maxTicket, ledger, resp.GetQueries())
}

// validateListPreparedQueries checks a registry listing against the model:
// legal iff some candidate base holds exactly these names, each with the same
// target and the byte-identical stored filter.
func (c *Checker) validateListPreparedQueries(maxTicket uint64, ledger string, served []*commonpb.PreparedQuery) {
	if c.matchesModel(maxTicket, "PQLIST", func(base oracle.GlobalState) bool {
		lc, exists := base.Lifecycle(ledger)
		if !exists || lc.Deleted {
			return false
		}

		return registryMatches(base.Ledger(ledger), served)
	}) {
		return
	}

	assert.Unreachable("singleton_driver_model: prepared query listing outside model", internal.Details{
		"ledger":       ledger,
		"rows":         len(served),
		"serverQuery":  describePreparedQueries(served),
		"modelQueries": c.modelPreparedQueries(ledger),
	})
}

// registryMatches compares a served listing against one base's registry. The
// listing is unordered by contract, so it is compared as a keyed set; the
// filter comparison is exact (EqualVT), which is what makes a stale or
// half-applied update visible.
func registryMatches(ls oracle.LedgerState, served []*commonpb.PreparedQuery) bool {
	if len(served) != ls.PreparedQueries().Len() {
		return false
	}

	seen := make(map[string]struct{}, len(served))
	for _, q := range served {
		if _, duplicate := seen[q.GetName()]; duplicate {
			return false
		}
		seen[q.GetName()] = struct{}{}

		stored, ok := ls.PreparedQuery(q.GetName())
		if !ok || stored.GetTarget() != q.GetTarget() || !stored.GetFilter().EqualVT(q.GetFilter()) {
			return false
		}
	}

	return true
}

// modelPreparedQueries renders the committed registry for a finding's
// diagnostics. Acquires c.mu.
func (c *Checker) modelPreparedQueries(ledger string) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	ls := c.modelState.Ledger(ledger)

	out := make([]*commonpb.PreparedQuery, 0, ls.PreparedQueries().Len())
	for _, name := range ls.PreparedQueryNames() {
		q, _ := ls.PreparedQuery(name)
		out = append(out, q)
	}

	return describePreparedQueries(out)
}

// --- ExecutePreparedQuery ------------------------------------------------

// pqErrKind buckets an ExecutePreparedQuery failure. Everything but pqErrOther
// is a documented outcome the model can predict; pqErrOther is a finding unless
// the call was the deliberate target-misuse probe.
type pqErrKind int

const (
	pqErrNone pqErrKind = iota
	pqErrNotFound
	pqErrIndex
	pqErrCompilation
	pqErrAggregateTarget
	pqErrLedgerNotFound
	pqErrOther
)

// classifyPreparedExecError buckets err by stable wire signals, never by
// message text. Query-mode validation has no ErrorInfo reason and is identified
// by its InvalidArgument status code.
func classifyPreparedExecError(err error) pqErrKind {
	switch {
	case err == nil:
		return pqErrNone
	case internal.HasErrorReason(err, "PREPARED_QUERY_NOT_FOUND"):
		return pqErrNotFound
	case isIndexNotFound(err), isIndexNotReady(err):
		return pqErrIndex
	case internal.HasErrorReason(err, "FILTER_COMPILATION_ERROR"):
		return pqErrCompilation
	case status.Code(err) == codes.InvalidArgument:
		return pqErrAggregateTarget
	case internal.HasErrorReason(err, "LEDGER_NOT_FOUND"):
		return pqErrLedgerNotFound
	default:
		return pqErrOther
	}
}

// asIndexedErrKind projects a prepared-query failure onto the indexed-query
// vocabulary, so indexedQueryOutcomeLegal — which already encodes the index
// lifecycle and retype-window rules — can be reused verbatim.
func asIndexedErrKind(kind pqErrKind) indexedErrKind {
	switch kind {
	case pqErrIndex:
		return indexedErrNotReady
	case pqErrCompilation:
		return indexedErrCompilation
	default:
		return indexedErrNone
	}
}

// runExecutePreparedQuery drives one ExecutePreparedQuery call and checks it
// against the model. The stored definition is snapshotted only to SHAPE the
// call (which parameters to bind, which mode is applicable); validation reads
// the definition from each candidate base.
func runExecutePreparedQuery(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	ledger, _ := pickLedgerReadTarget(src, c.liveLedgerNamesSnapshot(), 0)
	name := preparedQueryName(src)

	snapshot, ls := c.preparedQuerySnapshot(ledger, name)

	params, complete := genPreparedParams(src, ls, snapshot.GetFilter())

	// AGGREGATE_VOLUMES is only valid on an ACCOUNTS-target query. Rolled on a
	// non-ACCOUNTS one it becomes the misuse probe: the server must reject it.
	mode := commonpb.QueryMode_QUERY_MODE_LIST
	if snapshot != nil && oneIn(src, 3) {
		mode = commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES
	}

	if mode == commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES && oneIn(src, 4) {
		runAggregateReverseMisuse(ctx, client, ledger, name, params)

		return
	}

	if mode == commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES &&
		snapshot.GetTarget() != commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS {
		runAggregateTargetMisuse(ctx, client, c, ledger, name, params, complete)

		return
	}

	// The executor echoes the page size it was asked for, so this path asks for
	// one the server serves unchanged.
	_, pageSize := queryPageSize(src)
	reverse := mode == commonpb.QueryMode_QUERY_MODE_LIST && oneIn(src, 2)

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()

	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	responseFrontier := c.beginResponseFrontier()
	resp, err := client.ExecutePreparedQuery(readCtx, &servicepb.ExecutePreparedQueryRequest{
		Ledger:     ledger,
		QueryName:  name,
		Parameters: params,
		PageSize:   modelWireSize(pageSize),
		Mode:       mode,
		Reverse:    reverse,
	})

	maxTicket := responseFrontier()

	if err != nil && (internal.IsTransient(err) && !isIndexNotReady(err) || isShutdownError(err)) {
		return
	}

	call := preparedCall{
		ledger:   ledger,
		name:     name,
		params:   params,
		complete: complete,
		pageSize: pageSize,
		reverse:  reverse,
		errKind:  classifyPreparedExecError(err),
		err:      err,
	}

	if !complete {
		// Coverage trace for the deliberately spoiled binding: the rejection is
		// what the negative path exists to observe, so record that it happened
		// rather than inferring it from the absence of a finding.
		dbgf("PQPARAM spoiled errKind=%d", int(call.errKind))
	}

	if mode == commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES {
		_, aggregateResult := resp.GetResult().(*servicepb.ExecutePreparedQueryResponse_Aggregate)
		call.wrongResult = err == nil && !aggregateResult
		c.validateExecuteAggregate(maxTicket, call, resp.GetAggregate())

		return
	}

	cursor := resp.GetCursor()
	_, cursorResult := resp.GetResult().(*servicepb.ExecutePreparedQueryResponse_Cursor)
	call.wrongResult = err == nil && !cursorResult
	if !c.validateExecuteList(maxTicket, call, nil, cursor) {
		return
	}
	if call.errKind == pqErrNone && !preparedLinksLegal("", false, cursor) {
		return
	}
	if call.errKind == pqErrNone && complete && len(cursor.GetAccountData()) > 0 && filterHasBalanceParam(snapshot.GetFilter()) {
		// Coverage: a bound resolved from a parameter selected verified accounts.
		assert.Reachable("singleton_driver_model: parameterized balance bound served a verified prepared page", internal.Details{"ledger": ledger})
	}

	// One follow-on page, driven by the server's own cursor: the model's
	// after-key is the last row of the page just validated, so the opaque
	// cursor is never decoded.
	if call.errKind != pqErrNone || cursor.GetNext() == "" {
		return
	}

	c.runExecuteNextPage(src, ctx, client, call, cursor)
}

// preparedCall carries one ExecutePreparedQuery invocation's inputs and outcome
// through validation, keeping the validators' signatures readable.
type preparedCall struct {
	ledger      string
	name        string
	params      preparedParams
	complete    bool
	pageSize    int
	reverse     bool
	errKind     pqErrKind
	err         error
	wrongResult bool
}

// runExecuteNextPage issues the follow-on page for prev and validates it with
// the after-key derived from prev's last row. The cursor carries a position and
// no direction, so one page in four resumes in the opposite direction: the
// window then runs from that row back the way the first page came.
func (c *Checker) runExecuteNextPage(src *generation.Source,
	ctx context.Context,
	client servicepb.BucketServiceClient,
	call preparedCall,
	prev *commonpb.PreparedQueryCursor,
) {
	after := lastPageKey(prev)
	if len(after) == 0 {
		return
	}

	flipped := oneIn(src, 4)
	if flipped {
		call.reverse = !call.reverse
	}

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()

	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	responseFrontier := c.beginResponseFrontier()
	resp, err := client.ExecutePreparedQuery(readCtx, &servicepb.ExecutePreparedQueryRequest{
		Ledger:     call.ledger,
		QueryName:  call.name,
		Parameters: call.params,
		PageSize:   modelWireSize(call.pageSize),
		Cursor:     prev.GetNext(),
		Mode:       commonpb.QueryMode_QUERY_MODE_LIST,
		Reverse:    call.reverse,
	})

	maxTicket := responseFrontier()

	if err != nil && (internal.IsTransient(err) && !isIndexNotReady(err) || isShutdownError(err)) {
		return
	}

	call.errKind = classifyPreparedExecError(err)
	call.err = err
	_, cursorResult := resp.GetResult().(*servicepb.ExecutePreparedQueryResponse_Cursor)
	call.wrongResult = err == nil && !cursorResult

	if !c.validateExecuteList(maxTicket, call, after, resp.GetCursor()) || call.errKind != pqErrNone {
		return
	}
	if flipped {
		// Coverage: a cursor from one direction resumed the other way, and the
		// window back from its row matched the model.
		assert.Reachable("singleton_driver_model: prepared query page resumed in the opposite direction", internal.Details{
			"ledger":  call.ledger,
			"reverse": call.reverse,
		})
	}

	requestKey, _ := pagecursor.Decode(prev.GetNext())
	if !preparedLinksLegal(requestKey.Key, false, resp.GetCursor()) || resp.GetCursor().GetPrevious() == "" || !oneIn(src, 2) {
		return
	}

	c.runExecuteBackPage(ctx, client, call, resp.GetCursor())
}

// runExecuteBackPage follows a page's previous link. The back page is the
// window after the linking page's first row read the other way, served in
// query order, so it is validated as that window with its rows reversed and
// its previous link standing in for the next one.
func (c *Checker) runExecuteBackPage(ctx context.Context, client servicepb.BucketServiceClient, call preparedCall, from *commonpb.PreparedQueryCursor) {
	firstKey, first, _ := preparedPageEdges(from)

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()

	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	responseFrontier := c.beginResponseFrontier()
	resp, err := client.ExecutePreparedQuery(readCtx, &servicepb.ExecutePreparedQueryRequest{
		Ledger:     call.ledger,
		QueryName:  call.name,
		Parameters: call.params,
		PageSize:   modelWireSize(call.pageSize),
		Cursor:     from.GetPrevious(),
		Mode:       commonpb.QueryMode_QUERY_MODE_LIST,
		Reverse:    call.reverse,
	})

	maxTicket := responseFrontier()

	if err != nil && (internal.IsTransient(err) && !isIndexNotReady(err) || isShutdownError(err)) {
		return
	}

	call.errKind = classifyPreparedExecError(err)
	call.err = err
	_, cursorResult := resp.GetResult().(*servicepb.ExecutePreparedQueryResponse_Cursor)
	call.wrongResult = err == nil && !cursorResult

	cur := resp.GetCursor()
	if call.errKind == pqErrNone && !preparedLinksLegal(first, true, cur) {
		return
	}

	call.reverse = !call.reverse
	if c.validateExecuteList(maxTicket, call, firstKey, reversedPreparedPage(cur)) && call.errKind == pqErrNone {
		emitCoverage(true, coverageBackPageMessage, internal.Details{"ledger": call.ledger})
	}
}

// preparedPageEdges returns a page's first row as an entity key and the
// cursor keys of its first and last rows.
func preparedPageEdges(cur *commonpb.PreparedQueryCursor) (firstEntity []byte, first, last string) {
	if accts := cur.GetAccountData(); len(accts) > 0 {
		return []byte(accts[0].GetAddress()), accts[0].GetAddress(), accts[len(accts)-1].GetAddress()
	}

	if txs := cur.GetTransactionData(); len(txs) > 0 {
		return uint64EntityKey(txs[0].GetId()), strconv.FormatUint(txs[0].GetId(), 10), strconv.FormatUint(txs[len(txs)-1].GetId(), 10)
	}

	if ids := serverLogIDs(cur.GetLogData()); len(ids) > 0 {
		return uint64EntityKey(ids[0]), strconv.FormatUint(ids[0], 10), strconv.FormatUint(ids[len(ids)-1], 10)
	}

	return nil, "", ""
}

// reversedPreparedPage is a back page as the reversed-direction window it
// is: rows reversed, and its previous link as the resume link.
func reversedPreparedPage(cur *commonpb.PreparedQueryCursor) *commonpb.PreparedQueryCursor {
	out := &commonpb.PreparedQueryCursor{
		PageSize:        cur.GetPageSize(),
		HasMore:         cur.GetPrevious() != "",
		Next:            cur.GetPrevious(),
		AccountData:     slices.Clone(cur.GetAccountData()),
		TransactionData: slices.Clone(cur.GetTransactionData()),
		LogData:         slices.Clone(cur.GetLogData()),
	}
	slices.Reverse(out.GetAccountData())
	slices.Reverse(out.GetTransactionData())
	slices.Reverse(out.GetLogData())

	return out
}

// preparedLinksLegal holds a prepared page's links to the cursor contract,
// asserting when they break it.
func preparedLinksLegal(requestKey string, back bool, cur *commonpb.PreparedQueryCursor) bool {
	_, first, last := preparedPageEdges(cur)
	rows := len(cur.GetAccountData()) + len(cur.GetTransactionData()) + len(cur.GetLogData())
	if cursorLinksLegal(requestKey, back, first, last, rows, cur.GetNext(), cur.GetPrevious()) &&
		(!back || cur.GetHasMore() == (cur.GetNext() != "")) {
		return true
	}

	assert.Unreachable("singleton_driver_model: prepared query page links break the cursor contract", internal.Details{
		"cursor": requestKey, "back": back, "rows": rows, "next": cur.GetNext(), "previous": cur.GetPrevious(),
	})

	return false
}

// preparedQuerySnapshot returns the committed stored definition for (ledger,
// name) — nil when absent — alongside the ledger state the parameter generator
// draws plausible values from. Shaping only: validation re-reads the definition
// from each candidate base. Acquires c.mu.
func (c *Checker) preparedQuerySnapshot(ledger, name string) (*commonpb.PreparedQuery, oracle.LedgerState) {
	c.mu.Lock()
	defer c.mu.Unlock()

	ls := c.modelState.Ledger(ledger)
	q, _ := ls.PreparedQuery(name)

	return q, ls
}

// lastPageKey renders the model-side after-key of a page: the last account
// address, transaction id, or log id it returned. Empty when the page is empty
// — there is nothing to page past.
func lastPageKey(cur *commonpb.PreparedQueryCursor) []byte {
	if accts := cur.GetAccountData(); len(accts) > 0 {
		return []byte(accts[len(accts)-1].GetAddress())
	}

	if txs := cur.GetTransactionData(); len(txs) > 0 {
		return uint64EntityKey(txs[len(txs)-1].GetId())
	}

	if ids := serverLogIDs(cur.GetLogData()); len(ids) > 0 {
		return uint64EntityKey(ids[len(ids)-1])
	}

	return nil
}

func uint64EntityKey(v uint64) []byte {
	key := make([]byte, 8)
	binary.BigEndian.PutUint64(key, v)

	return key
}

// runAggregateTargetMisuse issues AGGREGATE_VOLUMES against a query whose
// stored target is not ACCOUNTS. The executor rejects that combination
// outright, so the only assertion is that it did reject with InvalidArgument;
// matching its message text would pin the driver to a string the server is free
// to reword.
func runAggregateTargetMisuse(
	ctx context.Context,
	client servicepb.BucketServiceClient,
	c *Checker,
	ledger, name string,
	params preparedParams,
	complete bool,
) {
	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()

	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	responseFrontier := c.beginResponseFrontier()
	resp, err := client.ExecutePreparedQuery(readCtx, &servicepb.ExecutePreparedQueryRequest{
		Ledger:     ledger,
		QueryName:  name,
		Parameters: params,
		Mode:       commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES,
	})

	maxTicket := responseFrontier()

	if err != nil && (internal.IsTransient(err) || isShutdownError(err)) {
		return
	}
	if err != nil {
		dbgf("PQAGGMISUSE rejected")
		assert.Reachable("singleton_driver_model: aggregate on a non-accounts prepared query rejected", internal.Details{
			"ledger": ledger,
			"query":  name,
		})
	}

	call := preparedCall{
		ledger: ledger, name: name, params: params, complete: complete,
		errKind: classifyPreparedExecError(err), err: err,
	}
	_, aggregateResult := resp.GetResult().(*servicepb.ExecutePreparedQueryResponse_Aggregate)
	call.wrongResult = err == nil && !aggregateResult
	c.validateExecuteAggregate(maxTicket, call, resp.GetAggregate())
}

// runAggregateReverseMisuse issues AGGREGATE_VOLUMES with reverse. The executor
// rejects that request shape before reading the ledger or the definition, so
// InvalidArgument is the only legal answer on every base and no model read is
// needed.
func runAggregateReverseMisuse(
	ctx context.Context,
	client servicepb.BucketServiceClient,
	ledger, name string,
	params preparedParams,
) {
	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	_, err := client.ExecutePreparedQuery(readCtx, &servicepb.ExecutePreparedQueryRequest{
		Ledger:     ledger,
		QueryName:  name,
		Parameters: params,
		Mode:       commonpb.QueryMode_QUERY_MODE_AGGREGATE_VOLUMES,
		Reverse:    true,
	})

	if err != nil && (internal.IsTransient(err) || isShutdownError(err)) {
		return
	}

	if status.Code(err) == codes.InvalidArgument {
		dbgf("PQAGGREVERSE rejected")
		assert.Reachable("singleton_driver_model: reverse aggregate on a prepared query rejected", internal.Details{
			"ledger": ledger,
			"query":  name,
		})

		return
	}

	assert.Unreachable("singleton_driver_model: reverse aggregate on a prepared query not rejected", internal.Details{
		"ledger": ledger,
		"query":  name,
		"params": describeParams(params),
		"error":  errorDetail(err),
	})
}

// --- LIST validation -----------------------------------------------------

// validateExecuteList checks one ExecutePreparedQuery LIST page. A page is
// legal iff SOME candidate base explains the whole outcome: the query's
// presence, its stored filter bound with the supplied parameters, the index
// lifecycle verdict, and the ordered window itself — all on the same base.
//
// after is the model-side cursor: "" for a first page, else the previous
// page's last key (address, transaction id, or log id). Reports whether the
// outcome matched the model.
func (c *Checker) validateExecuteList(maxTicket uint64, call preparedCall, after []byte, cur *commonpb.PreparedQueryCursor) bool {
	if call.errKind == pqErrOther || call.errKind == pqErrAggregateTarget {
		assert.Unreachable("singleton_driver_model: prepared query execution returned unexpected error", internal.Details{
			"ledger": call.ledger,
			"query":  call.name,
			"params": describeParams(call.params),
			"error":  call.err.Error(),
		})

		return false
	}
	if call.errKind == pqErrNone && cur.GetPageSize() != modelWireSize(call.pageSize) {
		assert.Unreachable("singleton_driver_model: prepared query cursor page size mismatch", internal.Details{
			"ledger": call.ledger, "query": call.name,
			"pageSize": cur.GetPageSize(), "expectedPageSize": call.pageSize,
		})

		return false
	}

	if c.matchesModel(maxTicket, "PQEXEC", func(base oracle.GlobalState) bool {
		if handled, legal := preparedLedgerOutcomeLegal(base, call); handled {
			return legal
		}

		return preparedListOutcomeLegal(base.Ledger(call.ledger), call, after, cur)
	}) {
		return true
	}

	serverRows, modelRows := c.preparedPageDiag(call, after, cur)

	assert.Unreachable("singleton_driver_model: prepared query page outside model", internal.Details{
		"ledger":       call.ledger,
		"query":        call.name,
		"params":       describeParams(call.params),
		"paramsFull":   call.complete,
		"after":        hex.EncodeToString(after),
		"pageSize":     call.pageSize,
		"reverse":      call.reverse,
		"errKind":      int(call.errKind),
		"error":        errorDetail(call.err),
		"indexes":      c.preparedIndexDiag(call),
		"hasMore":      cur.GetHasMore(),
		"rows":         len(cur.GetAccountData()) + len(cur.GetTransactionData()) + len(cur.GetLogData()),
		"serverRows":   serverRows,
		"modelRows":    modelRows,
		"modelQueries": c.modelPreparedQueries(call.ledger),
	})

	return false
}

// preparedLedgerOutcomeLegal handles lifecycle outcomes before validators read
// the ledger's retained model state. Deletion keeps that state for recreation,
// but ledger-scoped reads must return NotFound while the lifecycle is absent or
// deleted and must never serve the retained snapshot.
func preparedLedgerOutcomeLegal(base oracle.GlobalState, call preparedCall) (handled, legal bool) {
	lc, exists := base.Lifecycle(call.ledger)
	live := exists && !lc.Deleted
	if call.errKind == pqErrLedgerNotFound {
		return true, !live
	}
	if !live {
		return true, false
	}

	return false, false
}

// preparedListOutcomeLegal is the whole per-base verdict for a LIST page.
func preparedListOutcomeLegal(ls oracle.LedgerState, call preparedCall, after []byte, cur *commonpb.PreparedQueryCursor) bool {
	if call.wrongResult {
		return false
	}
	stored, exists := ls.PreparedQuery(call.name)
	if !exists {
		// The only outcome an absent query can produce.
		return call.errKind == pqErrNotFound
	}

	if call.errKind == pqErrNotFound {
		return false
	}
	if call.errKind == pqErrAggregateTarget {
		return false
	}

	bound, resolved := substituteParams(stored.GetFilter(), call.params)
	if !resolved {
		return unresolvedParamRejectionLegal(ls, bound, stored.GetTarget(), call.errKind)
	}

	return indexedQueryOutcomeLegal(ls, stored.GetTarget(), bound, preparedNeededIndexes(bound, stored.GetTarget()),
		asIndexedErrKind(call.errKind), rejectedIndexLabel(call.err),
		func(view oracle.LedgerState) bool {
			return preparedWindowMatches(view, call, stored.GetTarget(), bound, after, cur)
		})
}

// unresolvedParamRejectionLegal is the verdict for a base whose stored filter
// references a parameter the call did not supply, or supplied with the wrong
// value type. Such a base can only have produced a rejection — but not
// necessarily the parameter's own one: the compiler resolves an index before it
// resolves that leaf's parameter, so a filter that ALSO needs an index the base
// lacks legitimately fails on the index first. Both rejections are therefore
// legal; results never are.
func unresolvedParamRejectionLegal(
	ls oracle.LedgerState,
	bound *commonpb.QueryFilter,
	target commonpb.QueryTarget,
	errKind pqErrKind,
) bool {
	switch errKind {
	case pqErrCompilation:
		return true
	case pqErrIndex:
		for canon := range preparedNeededIndexes(bound, target) {
			if exists, active := ls.IndexState(canon); !exists || !active {
				return true
			}
		}

		return false
	default:
		return false
	}
}

// preparedNeededIndexes names the indexes a bound filter needs on its target.
// Log leaves use the same stream and opt-in date index as ordinary log queries.
func preparedNeededIndexes(bound *commonpb.QueryFilter, target commonpb.QueryTarget) map[string]struct{} {
	if target == commonpb.QueryTarget_QUERY_TARGET_LOGS {
		return neededLogIndexes(bound)
	}

	needed := map[string]struct{}{}
	neededIndexCanonicals(bound, target, needed)

	return needed
}

// preparedWindowMatches compares one page against the window the base predicts.
// Prepared execution walks the entity keyspace ascending, or descending with
// call.reverse, and the after-key is exclusive in both directions.
func preparedWindowMatches(
	ls oracle.LedgerState,
	call preparedCall,
	target commonpb.QueryTarget,
	bound *commonpb.QueryFilter,
	after []byte,
	cur *commonpb.PreparedQueryCursor,
) bool {
	if cur.GetHasMore() != (cur.GetNext() != "") {
		return false
	}

	switch target {
	case commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS:
		return preparedAccountPageMatches(ls, call, bound, string(after), cur)
	case commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS:
		return len(cur.GetAccountData()) == 0 && len(cur.GetLogData()) == 0 &&
			preparedTransactionPageMatches(ls, call, bound, after, cur)
	case commonpb.QueryTarget_QUERY_TARGET_LOGS:
		return len(cur.GetAccountData()) == 0 && len(cur.GetTransactionData()) == 0 &&
			preparedLogPageMatches(ls, call, bound, after, cur)
	default:
		return false
	}
}

// preparedAccountPageMatches checks the rows, their content, and has_more. The
// account window is exact, so has_more is checkable: it is set iff a further
// row exists past the page.
func preparedAccountPageMatches(
	ls oracle.LedgerState,
	call preparedCall,
	bound *commonpb.QueryFilter,
	after string,
	cur *commonpb.PreparedQueryCursor,
) bool {
	if len(cur.GetTransactionData()) > 0 || len(cur.GetLogData()) > 0 {
		return false
	}

	serverAccts := cur.GetAccountData()

	// One row past the page tells us whether the server was right to advertise
	// more, without a second window computation.
	probe := preparedAccountProbe(ls, bound, after, call.pageSize+1, call.reverse)

	want := probe
	if len(want) > call.pageSize {
		want = want[:call.pageSize]
	}

	if len(want) != len(serverAccts) || cur.GetHasMore() != (len(probe) > call.pageSize) {
		return false
	}

	for i, addr := range want {
		if serverAccts[i].GetAddress() != addr || !accountMatches(ls, addr, serverAccts[i]) {
			return false
		}
	}

	return true
}

// preparedLogPageMatches checks the same row facts as ordinary log queries,
// plus the prepared cursor's has_more flag.
func preparedLogPageMatches(
	ls oracle.LedgerState,
	call preparedCall,
	bound *commonpb.QueryFilter,
	after []byte,
	cur *commonpb.PreparedQueryCursor,
) bool {
	return preparedLogWindowMatches(ls, call, bound, after, serverLogRows(cur.GetLogData()), cur.GetHasMore())
}

// preparedLogWindowMatches permits unknown-date rows to match or not, while
// requiring every known match. The suffix must explain has_more on that same
// page: a required row forces it, and any possible row can justify it.
func preparedLogWindowMatches(ls oracle.LedgerState, call preparedCall, bound *commonpb.QueryFilter, after []byte, page []serverLogRow, hasMore bool) bool {
	rows := preparedLogWindowRows(ls, call.ledger, bound, after, call.reverse)
	if !logRowsMatch(call.ledger, rows, call.pageSize, page) {
		return false
	}

	if hasMore && len(page) != call.pageSize {
		return false
	}

	if len(page) > 0 {
		after = uint64EntityKey(page[len(page)-1].id)
	}

	remaining := preparedLogWindowRows(ls, call.ledger, bound, after, call.reverse)
	if hasMore {
		return len(remaining) > 0
	}

	for _, row := range remaining {
		if row.required {
			return false
		}
	}

	return true
}

func preparedTransactionPageMatches(ls oracle.LedgerState, call preparedCall, bound *commonpb.QueryFilter, after []byte, cur *commonpb.PreparedQueryCursor) bool {
	page := cur.GetTransactionData()
	rows := preparedTransactionWindowRows(ls, bound, after, call.reverse)
	if !txRowsMatch(ls, rows, call.pageSize, page) {
		return false
	}
	if cur.GetHasMore() && len(page) != call.pageSize {
		return false
	}
	if len(page) > 0 {
		after = uint64EntityKey(page[len(page)-1].GetId())
	}
	remaining := preparedTransactionWindowRows(ls, bound, after, call.reverse)
	if cur.GetHasMore() {
		return len(remaining) > 0
	}
	for _, row := range remaining {
		if row.required {
			return false
		}
	}

	return true
}

// preparedTransactionWindowRows orders by transaction id. transactionWindowRows
// takes the ad-hoc ListTransactions flag, whose default is newest-first, so the
// prepared ascending order is its reverse=true.
func preparedTransactionWindowRows(ls oracle.LedgerState, bound *commonpb.QueryFilter, after []byte, reverse bool) []txWindowRow {
	rows := transactionWindowRows(ls, bound, 0, !reverse)

	return filterPreparedRows(rows, after, reverse, func(row txWindowRow) []byte { return uint64EntityKey(row.id) })
}

func preparedLogWindowRows(ls oracle.LedgerState, ledger string, bound *commonpb.QueryFilter, after []byte, reverse bool) []logWindowRow {
	rows := logWindowRows(ls, ledger, bound, 0, false)
	if reverse {
		slices.Reverse(rows)
	}

	return filterPreparedRows(rows, after, reverse, func(row logWindowRow) []byte { return uint64EntityKey(row.id) })
}

// filterPreparedRows drops the rows at or before the raw after-key in the
// walk's direction. The comparison is on raw entity bytes, as the server's is.
func filterPreparedRows[T any](rows []T, after []byte, reverse bool, key func(T) []byte) []T {
	if after == nil {
		return rows
	}
	kept := rows[:0]
	for _, row := range rows {
		cmp := bytes.Compare(key(row), after)
		if reverse && cmp < 0 || !reverse && cmp > 0 {
			kept = append(kept, row)
		}
	}

	return kept
}

// --- AGGREGATE_VOLUMES validation ----------------------------------------

// validateExecuteAggregate checks an AGGREGATE_VOLUMES result. The aggregate is
// the flat sum of every matching account's volume cells, one bucket per
// (asset, color) — ExecutePreparedQuery exposes no grouping, max-precision or
// colour-collapse option, so the executor calls AggregateVolumes with the
// zero-valued AggregateOptions.
//
// Bucket PRESENCE is asserted, not just the sums: a zero-valued cell the server
// purged but the model kept (or the reverse) changes the bucket set while
// leaving every total identical, and comparing sums alone would miss it.
func (c *Checker) validateExecuteAggregate(maxTicket uint64, call preparedCall, agg *commonpb.AggregateResult) {
	if c.matchesModel(maxTicket, "PQAGG", func(base oracle.GlobalState) bool {
		if handled, legal := preparedLedgerOutcomeLegal(base, call); handled {
			return legal
		}

		return preparedAggregateOutcomeLegal(base.Ledger(call.ledger), call, agg)
	}) {
		return
	}

	assert.Unreachable("singleton_driver_model: prepared query aggregate outside model", internal.Details{
		"ledger":        call.ledger,
		"query":         call.name,
		"params":        describeParams(call.params),
		"errKind":       int(call.errKind),
		"error":         errorDetail(call.err),
		"indexes":       c.preparedIndexDiag(call),
		"serverVolumes": describeAggregate(agg),
		"modelQueries":  c.modelPreparedQueries(call.ledger),
	})
}

func preparedAggregateOutcomeLegal(ls oracle.LedgerState, call preparedCall, agg *commonpb.AggregateResult) bool {
	if call.wrongResult {
		return false
	}
	stored, exists := ls.PreparedQuery(call.name)
	if !exists {
		return call.errKind == pqErrNotFound
	}

	if call.errKind == pqErrNotFound {
		return false
	}

	// The call was shaped for an ACCOUNTS-target query; a base holding another
	// target explains only the rejection, which runAggregateTargetMisuse owns.
	if stored.GetTarget() != commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS {
		return call.errKind == pqErrAggregateTarget
	}
	if call.errKind == pqErrOther || call.errKind == pqErrAggregateTarget {
		return false
	}

	bound, resolved := substituteParams(stored.GetFilter(), call.params)
	if !resolved {
		return unresolvedParamRejectionLegal(ls, bound, stored.GetTarget(), call.errKind)
	}

	return indexedQueryOutcomeLegal(ls, stored.GetTarget(), bound, preparedNeededIndexes(bound, stored.GetTarget()),
		asIndexedErrKind(call.errKind), rejectedIndexLabel(call.err),
		func(view oracle.LedgerState) bool {
			return aggregateMatches(view, bound, agg)
		})
}

// aggregateMatches folds the base's volume cells over the accounts the filter
// selects and compares the bucket set and every total exactly. A prepared query
// carries no result-stage options, so the fold runs with none.
func aggregateMatches(ls oracle.LedgerState, bound *commonpb.QueryFilter, agg *commonpb.AggregateResult) bool {
	if len(agg.GetGroups()) != 0 {
		return false
	}

	got, ok := serverAggregate(agg)
	if !ok {
		// One entry per bucket: a repeated bucket is a server-side fold bug that
		// summing into a map would silently absorb.
		return false
	}

	return aggEqual(modelAggregate(ls, bound, aggOptions{}), got)
}

// describeAggregate renders an aggregate result for a finding's details,
// bucket-sorted so model and server renderings line up.
func describeAggregate(agg *commonpb.AggregateResult) string {
	parts := make([]string, 0, len(agg.GetVolumes()))
	for _, v := range agg.GetVolumes() {
		parts = append(parts, fmt.Sprintf("%s/%s=%s:%s", v.GetAsset(), v.GetColor(), v.GetInput().DecimalString(), v.GetOutput().DecimalString()))
	}

	sort.Strings(parts)

	return strings.Join(parts, " ")
}

// preparedPageDiag renders the page the server returned and the page the
// COMMITTED model state predicts for it, so a finding names the divergence
// instead of only reporting that one exists. Acquires c.mu.
func (c *Checker) preparedPageDiag(call preparedCall, after []byte, cur *commonpb.PreparedQueryCursor) (string, string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	ls := c.modelState.Ledger(call.ledger)

	stored, exists := ls.PreparedQuery(call.name)
	if !exists {
		return preparedServerRows(cur), "<query absent from committed state>"
	}

	bound, resolved := substituteParams(stored.GetFilter(), call.params)
	if !resolved {
		return preparedServerRows(cur), "<parameters unresolved against committed filter>"
	}

	switch stored.GetTarget() {
	case commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS:
		return preparedServerRows(cur), strings.Join(preparedAccountProbe(ls, bound, string(after), call.pageSize, call.reverse), ",")
	case commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS:
		rows := preparedTransactionWindowRows(ls, bound, after, call.reverse)
		ids := make([]uint64, 0, len(rows))
		for _, row := range rows {
			if row.required && len(ids) < call.pageSize {
				ids = append(ids, row.id)
			}
		}

		return preparedServerRows(cur), joinUint64(ids)
	case commonpb.QueryTarget_QUERY_TARGET_LOGS:
		rows := preparedLogWindowRows(ls, call.ledger, bound, after, call.reverse)
		ids := make([]uint64, 0, len(rows))
		for _, row := range rows {
			if row.required && len(ids) < call.pageSize {
				ids = append(ids, row.id)
			}
		}

		return preparedServerRows(cur), joinUint64(ids)
	default:
		return preparedServerRows(cur), "<non-executable target>"
	}
}

// preparedServerRows renders a page's keys, whichever target it carries.
func preparedServerRows(cur *commonpb.PreparedQueryCursor) string {
	if accts := cur.GetAccountData(); len(accts) > 0 {
		addrs := make([]string, len(accts))
		for i, a := range accts {
			addrs[i] = a.GetAddress()
		}

		return strings.Join(addrs, ",")
	}

	if txs := cur.GetTransactionData(); len(txs) > 0 {
		ids := make([]uint64, len(txs))
		for i, tx := range txs {
			ids[i] = tx.GetId()
		}

		return joinUint64(ids)
	}

	if ids := serverLogIDs(cur.GetLogData()); len(ids) > 0 {
		return joinUint64(ids)
	}

	return ""
}

// errorDetail renders an observed error for a finding's details.
func errorDetail(err error) string {
	if err == nil {
		return ""
	}

	return err.Error()
}

// preparedIndexDiag names the indexes the committed stored filter needs and the
// state the model holds each one in — the pair a not-ready verdict turns on.
// Acquires c.mu.
func (c *Checker) preparedIndexDiag(call preparedCall) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	ls := c.modelState.Ledger(call.ledger)

	stored, exists := ls.PreparedQuery(call.name)
	if !exists {
		return "<query absent from committed state>"
	}

	bound, resolved := substituteParams(stored.GetFilter(), call.params)
	if !resolved {
		return "<parameters unresolved against committed filter>"
	}

	needed := preparedNeededIndexes(bound, stored.GetTarget())
	if len(needed) == 0 {
		return "<none needed>"
	}

	canons := make([]string, 0, len(needed))
	for canon := range needed {
		canons = append(canons, canon+"="+indexStateLabelFull(ls, canon))
	}

	sort.Strings(canons)

	return strings.Join(canons, " ")
}

// preparedAccountProbe is the ordered account window for a bound ACCOUNTS
// filter, one row longer than the page so has_more is checkable, descending
// when reverse.
func preparedAccountProbe(ls oracle.LedgerState, bound *commonpb.QueryFilter, after string, limit int, reverse bool) []string {
	return accountWindow(ls, bound, after, limit, reverse)
}
