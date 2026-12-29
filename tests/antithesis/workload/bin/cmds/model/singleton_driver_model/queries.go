package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/holiman/uint256"
	"google.golang.org/grpc"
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

// Query reads exercise ListAccounts / ListTransactions — the filtered,
// paginated, ordered read surface. A list page is a deterministic ordered
// window: given the filter, the sort order, the cursor, the page size, and the
// reverse flag, exactly one slice of the matching entities is correct. The
// model reproduces that slice over a candidate base and checks the streamed
// page element-for-element, so both membership and order are validated.
//
// Ordering (server): accounts by address bytes, transactions by id, ascending;
// reverse flips it. The cursor is exclusive in both directions — forward drops
// keys <= cursor, reverse drops keys >= cursor (PaginateForward / listDescFiltered).
//
// Index gating: the server's filter compiler serves most conditions from a
// created index and rejects the query when the index is absent or not yet
// ready. The generator churns the full index lifecycle (indexes.go), so every
// index-backed filter routes through the per-filter needed-set validation
// (neededIndexCanonicals + validateIndexedAccountQuery /
// validateIndexedTransactionQuery): results require every needed index and an
// exact window, a not-ready rejection is legal only while some needed index is
// not active, and a kind-mismatched Field leaf must be rejected as a
// compilation error. The index-free conditions — universe,
// address-on-accounts, reverted, the tx-id builtin, and boolean compositions
// of these — always return the window the model computes.

// serverDefaultPageSize and serverMaxPageSize mirror ctrl.DefaultPageSize and
// ctrl.MaxPageSize, the bounds the server's own ClampPageSize applies. Mirrored
// rather than imported so the driver binary does not link the controller;
// TestEffectivePageSize_MirrorsTheServerClamp pins the two together.
const (
	serverDefaultPageSize = 100
	serverMaxPageSize     = 1000
)

// queryPageSize rolls the page size a query read asks for, with the size the
// server will actually use. Most rolls stay small so pages truncate often and
// the resume token is exercised; one in sixteen leaves the size to the server
// (0) and one in thirty-two asks past the maximum — the two requests the server
// answers with a size of its own choosing.
func queryPageSize(src *generation.Source) (requested, effective int) {
	switch {
	case oneIn(src, 32):
		requested = serverMaxPageSize + 1 + int(src.Uint64Range(0, 64-1)) // #nosec G115 -- the generator bounds the offset to 63.
	case oneIn(src, 16):
		requested = 0
	default:
		requested = int(generation.Choice(src, []uint8{1, 2, 3, 5, 10, 50}))
	}

	return requested, effectivePageSize(requested)
}

// effectivePageSize is the size the server serves a request of this size with,
// mirroring ctrl.ClampPageSize. The model must size its window with this, never
// with what the driver asked for: a page the server capped at its own maximum is
// not a short page, and one it defaulted is not an empty request.
func effectivePageSize(requested int) int {
	if requested == 0 {
		return serverDefaultPageSize
	}

	if requested > serverMaxPageSize {
		return serverMaxPageSize
	}

	return requested
}

// noteClampedPageSize records the reads where the server, not the driver, chose
// the page size. One literal per substitution — Antithesis catalogues assertions
// by literal, and the two paths are different branches of ClampPageSize.
func noteClampedPageSize(requested, effective int) {
	switch {
	case requested == 0:
		assert.Reachable("singleton_driver_model: page size left to the server default", internal.Details{"effective": effective})
	case requested > effective:
		assert.Reachable("singleton_driver_model: page size clamped to the server maximum", internal.Details{"requested": requested})
	}
}

// runAccountQuery issues a linearizable ListAccounts and checks the streamed
// page against the model's ordered window (see validateAccountQuery). Filters
// cover indexed and index-free reads plus missing-index and invalid-kind probes.
func runAccountQuery(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	ledger, _ := pickLedgerReadTarget(src, c.liveLedgerNamesSnapshot(), 0)
	filter := rollFilterShape(src, genAccountFilter(src, c.sampleAccountFilterSeeds(src, ledger)))
	needed := map[string]struct{}{}
	neededIndexCanonicals(filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, needed)
	_, _, bareAsset := hasAssetTarget(filter)
	invalidTarget := bareLeaf(filter) && filterInvalidForTarget(filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
	refused := classifyRejectedFilter(filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
	requestedPageSize, pageSize := queryPageSize(src)
	noteClampedPageSize(requestedPageSize, pageSize)
	reverse := generation.Choice(src, []uint8{0, 1}) == 1

	var cursor string
	if generation.Choice(src, []uint8{0, 1}) == 0 {
		cursor = poolAddress(src)
	}

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	// A linearizable read is served from a main-store snapshot at a fixed Raft
	// horizon at or past every bulk whose response this driver has observed;
	// when the filter consults an index, the read projection is certified up
	// to that horizon too (EN-1946). The snapshot therefore holds at least
	// every state the drain gate may fold into modelState while the read is
	// in flight, and the ordered window stays representable by a candidate
	// base.
	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")
	responseFrontier := c.beginResponseFrontier()
	stream, err := client.ListAccounts(readCtx, &servicepb.ListAccountsRequest{
		Ledger: ledger,
		Options: &commonpb.ListOptions{
			PageSize: modelWireSize(requestedPageSize),
			Cursor:   pageToken(cursor),
			Reverse:  reverse,
			Filter:   filter,
		},
	})

	var (
		accounts          []*commonpb.Account
		next              string
		nextRaw, previous string
	)

	if err == nil {
		accounts, err = drainStream(stream)
	}

	if err == nil {
		next = nextCursorOf(stream)
		nextRaw, previous = nextTokenOf(stream), previousTokenOf(stream)
	}

	// High-water at the read's completion: only bulks dispatched by now could be
	// reflected in the page. Captured before validation so later dispatches
	// aren't folded into this read's candidate states.
	maxTicket := responseFrontier()

	if err != nil {
		if (internal.IsTransient(err) && !isIndexNotReady(err)) || isShutdownError(err) {
			return
		}
		if status.Code(err) == codes.NotFound {
			c.validateLedgerNotFound(maxTicket, ledger, "ListAccounts")

			return
		}
		if handleInvalidTargetError(invalidTarget, "account", ledger, filter, err) {
			return
		}
		if hasAssetPrecisionOverflow(filter) && status.Code(err) == codes.InvalidArgument && internal.HasErrorReason(err, "FILTER_COMPILATION_ERROR") {
			// Coverage: the one-byte precision cell is enforced at dispatch.
			assert.Reachable("singleton_driver_model: has-asset precision overflow rejected", internal.Details{"ledger": ledger})

			return
		}
		if c.handleRejectedFilterError(maxTicket, refused, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, ledger, filter, err) {
			return
		}
		if bareAsset {
			// The account-by-asset index governs this filter's outcome; a not-ready
			// error is legal while the index is absent or ambiguous.
			c.validateAssetAccountQuery(maxTicket, ledger, filter, cursor, pageSize, reverse, nil, next, err)

			return
		}
		if len(needed) > 0 {
			c.validateIndexedAccountQuery(maxTicket, ledger, filter, needed, cursor, pageSize, reverse, nil, next, err)

			return
		}

		assert.Unreachable("singleton_driver_model: ListAccounts returned unexpected error", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"error":  err.Error(),
		})

		return
	}

	first := ""
	if len(accounts) > 0 {
		first = accounts[0].GetAddress()
	}
	if !cursorLinksLegal(cursor, false, first, lastAccountKey(accounts), len(accounts), nextRaw, previous) {
		assert.Unreachable("singleton_driver_model: account page links break the cursor contract", internal.Details{
			"ledger": ledger, "cursor": cursor, "rows": len(accounts), "next": nextRaw, "previous": previous,
		})

		return
	}

	if invalidTarget {
		// The filter carries a condition invalid on this target; the server must
		// reject it, not stream rows.
		assert.Unreachable("singleton_driver_model: target-invalid account query returned results", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"rows":   len(accounts),
		})

		return
	}

	if assertRefusedFilterServedNothing(refused, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, ledger, filter, len(accounts)) {
		return
	}

	if bareAsset {
		c.validateAssetAccountQuery(maxTicket, ledger, filter, cursor, pageSize, reverse, accounts, next, nil)

		return
	}

	if len(needed) > 0 {
		c.validateIndexedAccountQuery(maxTicket, ledger, filter, needed, cursor, pageSize, reverse, accounts, next, nil)

		return
	}

	c.validateAccountQuery(maxTicket, ledger, filter, cursor, pageSize, reverse, accounts, next)
}

// accountFilterSeeds carries committed-state samples the account filter
// generator aims at: declared fields with sample values, and volume cells with
// their balances.
type accountFilterSeeds struct {
	fields   []fieldSeed
	balances []balanceSeed
}

// sampleAccountFilterSeeds snapshots the ledger's account filter seeds.
// Acquires c.mu.
func (c *Checker) sampleAccountFilterSeeds(src *generation.Source, ledger string) accountFilterSeeds {
	c.mu.Lock()
	defer c.mu.Unlock()

	return accountFilterSeedsOf(src, c.modelState.Ledger(ledger))
}

// accountFilterSeedsOf is the lock-free core of sampleAccountFilterSeeds, for
// callers that already hold a committed state snapshot.
func accountFilterSeedsOf(src *generation.Source, ls oracle.LedgerState) accountFilterSeeds {
	return accountFilterSeeds{
		fields:   sampleFieldSeeds(ls, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS),
		balances: sampleBalanceSeeds(src, ls),
	}
}

// runTransactionQuery issues a linearizable ListTransactions and checks the
// streamed page against the model's ordered window (see validateTransactionQuery).
// Filters cover indexed and index-free reads plus missing-index and invalid-kind probes.
func runTransactionQuery(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	ledger, _ := pickLedgerReadTarget(src, c.liveLedgerNamesSnapshot(), 0)
	filter := genTransactionFilter(src, c.sampleTxFilterSeeds(src, ledger))
	unsupportedBuiltin := false
	if probe, rolledProbe := rollUnsupportedBuiltinField(src); rolledProbe {
		filter, unsupportedBuiltin = probe, true
	} else {
		filter = rollFilterShape(src, filter)
	}
	needed := map[string]struct{}{}
	neededIndexCanonicals(filter, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, needed)
	invalidTarget := bareLeaf(filter) && filterInvalidForTarget(filter, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS)
	refused := classifyRejectedFilter(filter, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS)
	requestedPageSize, pageSize := queryPageSize(src)
	noteClampedPageSize(requestedPageSize, pageSize)
	reverse := generation.Choice(src, []uint8{0, 1}) == 1

	var (
		cursor  string
		afterID uint64
	)

	malformed, rolled := rollMalformedCursor(src)
	switch {
	case rolled:
		cursor = malformed
	case generation.Choice(src, []uint8{0, 1}) == 0:
		afterID = 1 + src.Uint64Range(0, 256-1)
		cursor = pageToken(strconv.FormatUint(afterID, 10))
	}

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	// A linearizable read is served from a main-store snapshot at a fixed Raft
	// horizon at or past every bulk whose response this driver has observed;
	// when the filter consults an index, the read projection is certified up
	// to that horizon too (EN-1946). The snapshot therefore holds at least
	// every state the drain gate may fold into modelState while the read is
	// in flight, and the ordered window stays representable by a candidate
	// base.
	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")
	responseFrontier := c.beginResponseFrontier()
	stream, err := client.ListTransactions(readCtx, &servicepb.ListTransactionsRequest{
		Ledger: ledger,
		Options: &commonpb.ListOptions{
			PageSize: modelWireSize(requestedPageSize),
			Cursor:   cursor,
			Reverse:  reverse,
			Filter:   filter,
		},
	})

	var (
		txs               []*commonpb.Transaction
		next              string
		nextRaw, previous string
	)

	if err == nil {
		txs, err = drainStream(stream)
	}

	if err == nil {
		next = nextCursorOf(stream)
		nextRaw, previous = nextTokenOf(stream), previousTokenOf(stream)
	}

	maxTicket := responseFrontier()

	if err != nil {
		if (internal.IsTransient(err) && !isIndexNotReady(err)) || isShutdownError(err) {
			return
		}
		if handleMalformedCursorError(rolled, "transaction", cursor, err) {
			return
		}
		if status.Code(err) == codes.NotFound {
			c.validateLedgerNotFound(maxTicket, ledger, "ListTransactions")

			return
		}
		if handleUnsupportedBuiltinError(unsupportedBuiltin, ledger, filter, err) {
			return
		}
		if handleInvalidTargetError(invalidTarget, "transaction", ledger, filter, err) {
			return
		}
		if c.handleRejectedFilterError(maxTicket, refused, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, ledger, filter, err) {
			return
		}
		if len(needed) > 0 {
			c.validateIndexedTransactionQuery(maxTicket, ledger, filter, needed, afterID, pageSize, reverse, nil, next, err)

			return
		}

		assert.Unreachable("singleton_driver_model: ListTransactions returned unexpected error", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"error":  err.Error(),
		})

		return
	}

	if rolled {
		assert.Unreachable("singleton_driver_model: malformed transaction cursor returned results", internal.Details{
			"cursor": cursor,
			"rows":   len(txs),
		})

		return
	}

	requestKey, first := "", ""
	if afterID > 0 {
		requestKey = strconv.FormatUint(afterID, 10)
	}
	if len(txs) > 0 {
		first = strconv.FormatUint(txs[0].GetId(), 10)
	}
	if !cursorLinksLegal(requestKey, false, first, lastTransactionKey(txs), len(txs), nextRaw, previous) {
		assert.Unreachable("singleton_driver_model: transaction page links break the cursor contract", internal.Details{
			"ledger": ledger, "cursor": requestKey, "rows": len(txs), "next": nextRaw, "previous": previous,
		})

		return
	}

	if unsupportedBuiltin {
		assert.Unreachable("singleton_driver_model: unsupported builtin uint field returned results", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"rows":   len(txs),
		})

		return
	}

	if invalidTarget {
		assert.Unreachable("singleton_driver_model: target-invalid transaction query returned results", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"rows":   len(txs),
		})

		return
	}

	if assertRefusedFilterServedNothing(refused, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, ledger, filter, len(txs)) {
		return
	}

	if len(needed) > 0 {
		c.validateIndexedTransactionQuery(maxTicket, ledger, filter, needed, afterID, pageSize, reverse, txs, next, nil)

		return
	}

	c.validateTransactionQuery(maxTicket, ledger, filter, afterID, pageSize, reverse, txs, next)
}

// bareLeaf reports whether f is a single non-empty leaf, the only shape the
// target-invalid probes take.
func bareLeaf(f *commonpb.QueryFilter) bool {
	switch f.GetFilter().(type) {
	case nil, *commonpb.QueryFilter_And, *commonpb.QueryFilter_Or, *commonpb.QueryFilter_Not:
		return false
	default:
		return true
	}
}

// handleInvalidTargetError validates the error of a filter carrying a condition
// invalid on its target (e.g. reverted on accounts, account-has-asset on
// transactions). The server's rejectInvalidCondition runs before index checks,
// so this must be consulted before handleIndexGatedError; the expected outcome
// is InvalidArgument. Returns true when it has fully handled err.
func handleInvalidTargetError(invalidTarget bool, kind, ledger string, filter *commonpb.QueryFilter, err error) bool {
	if !invalidTarget {
		return false
	}

	if status.Code(err) == codes.InvalidArgument {
		// Coverage: the per-target validity rejection is actually exercised.
		// One literal per target — Antithesis catalogues assertions by literal,
		// and the two targets have disjoint invalid-condition sets.
		switch kind {
		case "account":
			assert.Reachable("singleton_driver_model: target-invalid query rejected on accounts", internal.Details{"ledger": ledger})
		default:
			assert.Reachable("singleton_driver_model: target-invalid query rejected on transactions", internal.Details{"ledger": ledger})
		}

		return true
	}

	assert.Unreachable("singleton_driver_model: target-invalid query returned unexpected error", internal.Details{
		"kind":   kind,
		"ledger": ledger,
		"filter": describeFilter(filter),
		"error":  err.Error(),
	})

	return true
}

// pageToken renders the model's exclusive resume key as a forward page
// token; the empty key is the first page.
func pageToken(key string) string {
	if key == "" {
		return ""
	}

	return pagecursor.Cursor{Key: key}.Encode()
}

// unsupportedBuiltinFields are the TransactionBuiltinIndex values that name a
// real index but not a uint64 one, so a BuiltinUintCondition cannot be built
// over them. resolveTxTimestampArm refuses them; nothing may serve a page.
var unsupportedBuiltinFields = []commonpb.TransactionBuiltinIndex{
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS,
}

// rollUnsupportedBuiltinField returns a range filter over a builtin field that
// carries no uint64 order, one read in twenty-four.
func rollUnsupportedBuiltinField(src *generation.Source) (*commonpb.QueryFilter, bool) {
	if !oneIn(src, 24) {
		return nil, false
	}

	lo, hi := uint64(1), uint64(1_000_000)

	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{BuiltinUint: &commonpb.BuiltinUintCondition{
		Field: generation.Choice(src, unsupportedBuiltinFields),
		Cond:  &commonpb.UintCondition{Min: &lo, Max: &hi},
	}}}, true
}

// handleUnsupportedBuiltinError validates the answer to a range over a builtin
// field with no uint64 order: a compilation rejection, never a page. Returns
// true when it has fully handled err.
func handleUnsupportedBuiltinError(unsupported bool, ledger string, filter *commonpb.QueryFilter, err error) bool {
	if !unsupported {
		return false
	}

	if status.Code(err) == codes.InvalidArgument {
		// Coverage: a builtin range the compiler has no index arm for is refused.
		assert.Reachable("singleton_driver_model: unsupported builtin uint field rejected", internal.Details{"ledger": ledger})

		return true
	}

	assert.Unreachable("singleton_driver_model: unsupported builtin uint field returned unexpected error", internal.Details{
		"ledger": ledger,
		"filter": describeFilter(filter),
		"error":  fmt.Sprint(err),
	})

	return true
}

// drainStream reads a server stream to exhaustion, returning every item in
// stream order. io.EOF is clean end-of-stream; any other error (a compile
// rejection surfaces on the first Recv) is returned alongside what was read.
func drainStream[T any](stream grpc.ServerStreamingClient[T]) ([]*T, error) {
	var out []*T
	for {
		item, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return out, err
		}

		out = append(out, item)
	}
}

// validateAccountQuery checks a ListAccounts page against the model: legal iff
// some candidate base's ordered window — filtered, sorted, cursor-skipped,
// page-capped — equals the streamed accounts position-for-position, each row's
// address AND its whole volumes/metadata snapshot matching on that same base,
// and the resume token that base's own window implies rides with it.
func (c *Checker) validateAccountQuery(maxTicket uint64, ledger string, filter *commonpb.QueryFilter, cursor string, pageSize int, reverse bool, serverAccts []*commonpb.Account, next string) {
	if c.matchesModel(maxTicket, "AQUERY", func(base oracle.GlobalState) bool {
		ls, live := liveLedgerState(base, ledger)
		if !live {
			return false
		}

		return accountPageMatches(ls, filter, cursor, pageSize, reverse, serverAccts, next)
	}) {
		for _, acct := range serverAccts {
			c.observeAccountDates(maxTicket, ledger, acct)
		}

		return
	}

	serverAddrs := make([]string, len(serverAccts))
	for i, a := range serverAccts {
		serverAddrs[i] = a.GetAddress()
	}

	assert.Unreachable("singleton_driver_model: account query outside model", internal.Details{
		"ledger":      ledger,
		"filter":      describeFilter(filter),
		"cursor":      cursor,
		"nextCursor":  next,
		"pageSize":    pageSize,
		"reverse":     reverse,
		"rows":        len(serverAccts),
		"serverAddrs": strings.Join(serverAddrs, ","),
		"modelAddrs":  strings.Join(c.modelAccountWindow(ledger, filter, cursor, pageSize, reverse), ","),
	})
}

// accountPageMatches reports whether the served page is ls's ordered window and
// the resume token published with it is the one that window implies. The window
// is computed one row long so the model sees the same peek the handler did: a
// row past the page is what makes a token mandatory.
func accountPageMatches(ls oracle.LedgerState, filter *commonpb.QueryFilter, cursor string, pageSize int, reverse bool, serverAccts []*commonpb.Account, next string) bool {
	want := accountWindow(ls, filter, cursor, pageSize+1, reverse)

	more := cursorForbidden
	if len(want) > pageSize {
		want = want[:pageSize]
		more = cursorRequired
	}

	if len(want) != len(serverAccts) {
		return false
	}

	for i, addr := range want {
		if serverAccts[i].GetAddress() != addr || !accountMatches(ls, addr, serverAccts[i]) {
			return false
		}
	}

	return nextCursorLegal(next, more, lastAccountKey(serverAccts), len(serverAccts), pageSize)
}

// lastAccountKey is the cursor an accounts page implies: the address of its last
// row (accountCursorOf), empty for a page that showed none.
func lastAccountKey(accounts []*commonpb.Account) string {
	if len(accounts) == 0 {
		return ""
	}

	return accounts[len(accounts)-1].GetAddress()
}

// modelAccountWindow returns the account window on the committed modelState — the
// base with no in-flight bulks folded — for a finding's diagnostics. Acquires c.mu.
func (c *Checker) modelAccountWindow(ledger string, filter *commonpb.QueryFilter, cursor string, pageSize int, reverse bool) []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return accountWindow(c.modelState.Ledger(ledger), filter, cursor, pageSize, reverse)
}

// validateTransactionQuery checks a ListTransactions page against the model:
// legal iff some candidate base's ordered window equals the streamed
// transactions position-for-position, each row matching the model record at its
// id (see txRecordMatches) on that same base.
func (c *Checker) validateTransactionQuery(maxTicket uint64, ledger string, filter *commonpb.QueryFilter, afterID uint64, pageSize int, reverse bool, serverTxs []*commonpb.Transaction, next string) {
	if c.matchesModel(maxTicket, "TXQUERY", func(base oracle.GlobalState) bool {
		ls, live := liveLedgerState(base, ledger)
		if !live {
			return false
		}

		return txWindowMatches(ls, filter, afterID, pageSize, reverse, serverTxs, next)
	}) {
		return
	}

	serverIds := make([]uint64, len(serverTxs))
	for i, t := range serverTxs {
		serverIds[i] = t.GetId()
	}

	assert.Unreachable("singleton_driver_model: transaction query outside model", internal.Details{
		"ledger":     ledger,
		"filter":     describeFilter(filter),
		"nextCursor": next,
		"afterId":    afterID,
		"pageSize":   pageSize,
		"reverse":    reverse,
		"rows":       len(serverTxs),
		"serverIds":  joinUint64(serverIds),
		"modelIds":   joinUint64(c.modelTransactionWindow(ledger, filter, afterID, pageSize, reverse)),
	})
}

// modelTransactionWindow returns the transaction window on the committed
// modelState — the base with no in-flight bulks folded — for a finding's
// diagnostics. Acquires c.mu.
func (c *Checker) modelTransactionWindow(ledger string, filter *commonpb.QueryFilter, afterID uint64, pageSize int, reverse bool) []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	return transactionWindow(c.modelState.Ledger(ledger), filter, afterID, pageSize, reverse)
}

// accountWindow is the model's prediction of a ListAccounts page: the ledger's
// accounts matching filter, in address order (reversed when reverse), with the
// exclusive cursor applied and capped at pageSize. Because the list is sorted,
// dropping every key past the cursor equals the server's contiguous prefix skip.
//
// The candidates are the current accounts: a has-asset leaf selects only
// accounts holding a volume cell, which the universe already contains.
func accountWindow(ls oracle.LedgerState, filter *commonpb.QueryFilter, cursor string, pageSize int, reverse bool) []string {
	universe := accountUniverse(ls)

	var window []string
	for _, addr := range universe {
		if matchAccountFilter(ls, filter, addr) {
			window = append(window, addr)
		}
	}

	if reverse {
		reverseStrings(window)
	}

	if cursor != "" {
		kept := window[:0]
		for _, addr := range window {
			if reverse && addr >= cursor || !reverse && addr <= cursor {
				continue
			}

			kept = append(kept, addr)
		}
		window = kept
	}

	if len(window) > pageSize {
		window = window[:pageSize]
	}

	return window
}

// transactionWindow is the required-row window — the ids a page must show when
// every filter verdict is known — capped at pageSize. Used for a finding's
// diagnostics; validation goes through txWindowMatches, which also handles
// optional rows.
func transactionWindow(ls oracle.LedgerState, filter *commonpb.QueryFilter, afterID uint64, pageSize int, reverse bool) []uint64 {
	var window []uint64
	for _, row := range transactionWindowRows(ls, filter, afterID, reverse) {
		if row.required {
			window = append(window, row.id)
		}
	}

	if len(window) > pageSize {
		window = window[:pageSize]
	}

	return window
}

// txWindowRow is one ordered candidate row of a predicted transaction page:
// required rows must appear in the server page, optional ones (a filter verdict
// hinging on a not-yet-learned server stamp) may.
type txWindowRow struct {
	id       uint64
	required bool
}

// transactionWindowRows is the ordered, cursor-filtered, UNTRUNCATED row
// sequence a ListTransactions page draws from. Truncation is the matcher's job
// (txWindowMatches) — optional rows may or may not consume page slots, so a
// fixed prefix cut would be wrong.
//
// The transactions endpoint INVERTS the API reverse flag (controller
// ListTransactions passes reverse=!reverse to listEntities): reverse=false
// yields newest-first (descending id), reverse=true yields oldest-first
// (ascending). This is the opposite of accounts, which follow reverse literally.
// Descending pages drop ids >= afterID (older-than cursor); ascending pages drop
// ids <= afterID (newer-than cursor) — mirroring PaginateReverse / PaginateForward.
func transactionWindowRows(ls oracle.LedgerState, filter *commonpb.QueryFilter, afterID uint64, reverse bool) []txWindowRow {
	descending := !reverse

	var rows []txWindowRow
	for _, rec := range ls.Txs().All() {
		match, known := matchTxFilter(ls, filter, rec)
		if known && !match {
			continue
		}

		rows = append(rows, txWindowRow{id: rec.Id(), required: known})
	}

	if descending {
		for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
			rows[i], rows[j] = rows[j], rows[i]
		}
	}

	if afterID != 0 {
		kept := rows[:0]
		for _, row := range rows {
			if descending && row.id >= afterID || !descending && row.id <= afterID {
				continue
			}

			kept = append(kept, row)
		}
		rows = kept
	}

	return rows
}

// txWindowMatches reports whether the server page is exactly a legal window
// over the candidate's row sequence: required rows appear in order (each
// content-matching its model record), optional rows may, nothing else does, a
// required row may only be missing past a full (truncated) page, and the resume
// token published with the page is the one the leftover rows imply.
func txWindowMatches(ls oracle.LedgerState, filter *commonpb.QueryFilter, afterID uint64, pageSize int, reverse bool, serverTxs []*commonpb.Transaction, next string) bool {
	rows := transactionWindowRows(ls, filter, afterID, reverse)
	if !txRowsMatch(ls, rows, pageSize, serverTxs) {
		return false
	}

	return nextCursorLegal(next, rowsLeftoverMore(leftoverTxRows(rows, serverTxs)), lastTransactionKey(serverTxs), len(serverTxs), pageSize)
}

func txRowsMatch(ls oracle.LedgerState, rows []txWindowRow, pageSize int, serverTxs []*commonpb.Transaction) bool {
	if len(serverTxs) > pageSize {
		return false
	}

	txs := ls.Txs()
	j := 0

	for _, row := range rows {
		if j == len(serverTxs) {
			if len(serverTxs) == pageSize {
				return true // full page — the remaining rows were truncated
			}
			if row.required {
				return false // page had room, yet a required row is missing
			}

			continue
		}

		if serverTxs[j].GetId() == row.id {
			if !txRecordMatches(txs.Get(int(row.id-1)), serverTxs[j]) { // #nosec G115 -- row IDs come from this model transaction list.
				return false
			}

			j++
		} else if row.required {
			return false
		}
	}

	return j == len(serverTxs)
}

// leftoverTxRows is the tail of rows the page did not consume.
func leftoverTxRows(rows []txWindowRow, serverTxs []*commonpb.Transaction) []txWindowRow {
	j, i := 0, 0
	for ; i < len(rows) && j < len(serverTxs); i++ {
		if serverTxs[j].GetId() == rows[i].id {
			j++
		}
	}

	return rows[i:]
}

// rowsLeftoverMore turns the rows a page left behind into the verdict on
// whether a resume cursor was owed: a required row certainly follows, rows whose
// filter verdict hinges on a stamp the model has not learned may or may not.
func rowsLeftoverMore(leftover []txWindowRow) cursorMore {
	more := cursorForbidden
	for _, row := range leftover {
		if row.required {
			return cursorRequired
		}

		more = cursorEither
	}

	return more
}

// lastTransactionKey is the cursor a transactions page implies: the id of its
// last row in decimal (txCursorOf), empty for a page that showed none.
func lastTransactionKey(txs []*commonpb.Transaction) string {
	if len(txs) == 0 {
		return ""
	}

	return strconv.FormatUint(txs[len(txs)-1].GetId(), 10)
}

// accountUniverse returns ls's account addresses — every address carrying a
// volume cell or a metadata entry — in ascending byte order, matching the
// server's merged V+M attribute scan (readstore.NewPebbleAccountIterator).
func accountUniverse(ls oracle.LedgerState) []string {
	seen := map[string]struct{}{}
	for k := range ls.Volumes().All() {
		seen[k.Address] = struct{}{}
	}
	for k := range ls.Metadata().All() {
		seen[k.Address] = struct{}{}
	}

	out := make([]string, 0, len(seen))
	for addr := range seen {
		out = append(out, addr)
	}

	sort.Strings(out)

	return out
}

// accountMatches reports whether the server account is exactly what the model
// holds for addr: the same volume cells (per asset and color, input and output,
// with balance = input - output) and the same metadata. metadataMatches is
// shared with the single GetAccount read.
func accountMatches(ls oracle.LedgerState, addr string, serverAcct *commonpb.Account) bool {
	return accountMatchesCollapsed(ls, addr, serverAcct, false)
}

// accountMatchesCollapsed is accountMatches for a read that asked the server to
// collapse colours: every colour of an asset is then summed into the uncolored
// bucket, so the model folds the same way before comparing.
func accountMatchesCollapsed(ls oracle.LedgerState, addr string, serverAcct *commonpb.Account, collapsed bool) bool {
	if !metadataMatches(ls, addr, serverAcct.GetMetadata()) {
		return false
	}

	if !accountDatesMatch(ls.Incarnation(addr), serverAcct) {
		return false
	}

	server := map[assetColor]struct{ in, out uint256.Int }{}
	for _, av := range serverAcct.GetVolumes() {
		var in, out uint256.Int
		vols := av.GetVolumes()
		if vols == nil || vols.GetInput() == nil || vols.GetOutput() == nil {
			return false
		}
		if err := in.SetFromDecimal(vols.GetInput().DecimalString()); err != nil {
			return false
		}
		if err := out.SetFromDecimal(vols.GetOutput().DecimalString()); err != nil {
			return false
		}
		if !balanceConsistent(vols, &in, &out) {
			return false
		}

		key := assetColor{Asset: av.GetAsset(), Color: av.GetColor()}
		if _, dup := server[key]; dup {
			return false
		}

		server[key] = struct{ in, out uint256.Int }{in, out}
	}

	got := make(map[assetColor]oracle.VolumePair, len(server))
	for key, v := range server {
		got[key] = oracle.VolumePair{Input: v.in, Output: v.out}
	}

	return accountVolumesMatch(ls, addr, got, collapsed)
}

// balanceConsistent reports whether a served volume entry carries the signed
// balance its input and output imply.
func balanceConsistent(vols *commonpb.VolumesWithBalance, in, out *uint256.Int) bool {
	if vols.GetBalance() == nil {
		return false
	}

	balance, err := vols.GetBalance().ToBigInt()

	return err == nil && balance.Cmp(new(big.Int).Sub(in.ToBig(), out.ToBig())) == 0
}

// txRecordView is the subset of oracle's (unexported) transaction record that
// the query and single-read validators compare against. Declaring the interface
// here lets both share txRecordMatches without oracle exporting the concrete type.
type txRecordView interface {
	Id() uint64
	Reference() string
	Postings() []*commonpb.Posting
	Metadata() map[string]*commonpb.MetadataValue
	Reverted() bool
	Timestamp() *commonpb.Timestamp
	InsertedAt() *commonpb.Timestamp
	RevertedBy() uint64
	RevertedAt() *commonpb.Timestamp
	Changed() bool
	RevertsTransaction() uint64
	IndexedAddrs() map[string]uint8
	PostCommitVolumes() map[oracle.VolumeKey]oracle.VolumePair
}

// txRecordMatches reports whether the model record rec is consistent with the
// server transaction: same id, reference, revert relationships, postings, and
// metadata. Timestamps follow the model's nil-means-server-dated convention — a
// nil model timestamp is unpredictable, so it is not checked; inserted_at and
// reverted_at are the same, and only a reverted record may carry the latter at
// all.
func txRecordMatches(rec txRecordView, serverTx *commonpb.Transaction) bool {
	tsOK := rec.Timestamp() == nil || rec.Timestamp().GetData() == serverTx.GetTimestamp().GetData()

	// inserted_at follows the same convention: server-assigned, so it is
	// checked only once learned — and once learned it also drives inserted_at
	// filter evaluation, so a row serving a different value must not pass.
	insOK := rec.InsertedAt() == nil || rec.InsertedAt().GetData() == serverTx.GetInsertedAt().GetData()

	var raOK bool
	switch {
	case rec.RevertedAt() != nil:
		raOK = serverTx.GetRevertedAt() != nil && rec.RevertedAt().GetData() == serverTx.GetRevertedAt().GetData()
	case rec.Reverted():
		raOK = true
	default:
		raOK = serverTx.GetRevertedAt() == nil
	}

	// updatedAt is the insertion stamp until a later change (metadata save or
	// delete, being reverted) moves it to that change's date; changes committed
	// before capability TransactionUpdatedAt activated leave it in place
	// (openapi.yml, TransactionResponse.updatedAt). The model knows neither the
	// change dates nor the activation point, so a changed row is bounded below
	// by insertedAt and an unchanged row must still serve insertedAt.
	updated, inserted := serverTx.GetUpdatedAt(), serverTx.GetInsertedAt()
	if (updated == nil) != (inserted == nil) || updated.GetData() < inserted.GetData() ||
		(!rec.Changed() && updated.GetData() != inserted.GetData()) {
		return false
	}

	if !pcvSnapshotMatches(rec.PostCommitVolumes(), serverTx.GetPostCommitVolumes()) {
		return false
	}

	return rec.Id() == serverTx.GetId() &&
		rec.Reference() == serverTx.GetReference() &&
		rec.Reverted() == serverTx.GetReverted() &&
		rec.RevertedBy() == serverTx.GetRevertedByTransaction() &&
		rec.RevertsTransaction() == serverTx.GetRevertsTransaction() &&
		tsOK && insOK && raOK &&
		postingsEqual(rec.Postings(), serverTx.GetPostings()) &&
		metaMapEqual(rec.Metadata(), serverTx.GetMetadata())
}

// pcvSnapshotMatches compares a served post-commit snapshot against the
// model's cell for cell, in both directions: an absent cell and a fabricated
// one are equally wrong, and so is a repeated one — only the first copy of a
// cell is ever read, so a duplicate would hide whatever the second carries.
func pcvSnapshotMatches(model map[oracle.VolumeKey]oracle.VolumePair, server *commonpb.PostCommitVolumes) bool {
	served := map[oracle.VolumeKey]struct{}{}

	for account, byAssets := range server.GetVolumesByAccount() {
		for _, entry := range byAssets.GetVolumes() {
			key := oracle.VolumeKey{Address: account, Asset: entry.GetAsset(), Color: entry.GetColor()}
			if _, dup := served[key]; dup {
				return false
			}

			served[key] = struct{}{}
		}
	}

	if len(served) != len(model) {
		return false
	}

	for key, vp := range model {
		gotIn, gotOut, ok := postCommitVolume(server, key)
		if !ok || vp.Input.Cmp(&gotIn) != 0 || vp.Output.Cmp(&gotOut) != 0 {
			return false
		}
	}

	return true
}

// --- Filter generation --------------------------------------------------

// maxQueryGenDepth bounds generated boolean nesting. It must stay well under
// domain.MaxFilterDepth (100), the depth the compiler rejects.
const maxQueryGenDepth = 3

// isIndexNotReady matches the server's index-building rejection. The reason
// rides codes.Unavailable (SDK retry predicates retry it), which puts it
// inside internal.IsTransient — so the generic transient bail must peel it
// off first: an index the model holds active answering INDEX_BUILDING is the
// exact finding the lifecycle coverage exists to catch, not a skippable blip.
func isIndexNotReady(err error) bool {
	return status.Code(err) == codes.Unavailable && internal.HasErrorReason(err, "INDEX_BUILDING")
}

// isIndexNotFound matches the server's index-absent rejection by its reason,
// not by the bare FailedPrecondition code — an unrelated precondition error
// must stay a finding instead of being explained away as a missing index.
func isIndexNotFound(err error) bool {
	return status.Code(err) == codes.FailedPrecondition && internal.HasErrorReason(err, "INDEX_NOT_FOUND")
}

// oneIn selects one of n Hegel integer choices (nominal weight 1/n).
// Hegel may bias integer draws; this is not a frequency guarantee.
// n must be in [1, 256].
func oneIn(src *generation.Source, n int) bool {
	choices := make([]uint8, n)
	for i := range choices {
		choices[i] = uint8(i)
	}

	return generation.Choice(src, choices) == 0
}

// genAccountFilter rolls a query filter for ListAccounts. The sequential rolls
// try an undeclared-field probe (1/8), a kind-mismatch probe (1/12), has-asset
// or a balance predicate (1/3, split evenly), a target-invalid condition
// (1/16), then the no-filter universe (1/4). These nominal weights apply only after earlier
// rolls miss; Hegel controls actual frequencies. The remaining choices mix
// declared metadata, has-asset and balance filters with address leaves or use
// index-free filters.
func genAccountFilter(src *generation.Source, seeds accountFilterSeeds) *commonpb.QueryFilter {
	switch {
	case oneIn(src, 8):
		// A Field leaf on an UNDECLARED key: the index-not-found probe.
		return filterMetaExists("undeclared-" + metaKey(src))
	case oneIn(src, 12):
		// A bare kind-mismatched Field leaf: the FILTER_COMPILATION probe.
		if f := genMismatchedFieldLeaf(src, seeds.fields); f != nil {
			return f
		}

		return filterMetaExists(metaKey(src))
	case oneIn(src, 3):
		if generation.Choice(src, []uint8{0, 1}) == 0 {
			return genAccountAssetFilter(src)
		}

		return genAccountBalanceFilter(src, seeds.balances)
	case oneIn(src, 16):
		// Target-invalid probe: a transactions-only condition, rejected on accounts.
		if generation.Choice(src, []uint8{0, 1}) == 0 {
			return filterReverted(true)
		}

		return filterTxIDRange(0, 255)
	case oneIn(src, 4):
		return nil // top-level universe (no filter)
	case generation.Choice(src, []uint8{0, 1}) == 0:
		return genAccountFilterIndexed(src, seeds, 0)
	default:
		return genAccountFilterFree(src, 0)
	}
}

// genAccountFilterIndexed rolls an accounts filter mixing metadata Field
// leaves (on declared keys), has-asset and balance leaves with the index-free
// address leaves.
func genAccountFilterIndexed(src *generation.Source, seeds accountFilterSeeds, depth int) *commonpb.QueryFilter {
	if depth >= maxQueryGenDepth || generation.Choice(src, []uint8{0, 1}) == 0 {
		if oneIn(src, 4) {
			return genAccountAssetFilter(src)
		}
		if oneIn(src, 3) {
			return genAccountBalanceFilter(src, seeds.balances)
		}
		if f := genFieldLeaf(src, seeds.fields); f != nil && generation.Choice(src, []uint8{0, 1, 2}) != 0 {
			return f
		}

		return genAccountFilterFree(src, depth)
	}

	return genBoolean(src, depth, func(d int) *commonpb.QueryFilter { return genAccountFilterIndexed(src, seeds, d) })
}

// genAccountFilterFree rolls a non-nil index-free accounts filter: an address
// prefix/exact leaf, or a boolean composition of the same. It never returns nil
// — universe is expressible only as the absent top-level filter (a nil child in
// a repeated And/Or field marshals as an empty condition the compiler rejects).
func genAccountFilterFree(src *generation.Source, depth int) *commonpb.QueryFilter {
	if depth >= maxQueryGenDepth || generation.Choice(src, []uint8{0, 1}) == 0 {
		// The role only selects an index on the transactions target; accounts
		// resolve the address the same way under any of the three.
		role := generation.Choice(src, []commonpb.AddressRole{
			commonpb.AddressRole_ADDRESS_ROLE_ANY,
			commonpb.AddressRole_ADDRESS_ROLE_SOURCE,
			commonpb.AddressRole_ADDRESS_ROLE_DESTINATION,
		})

		if generation.Choice(src, []uint8{0, 1}) == 0 {
			return filterAddrPrefixRole(poolName(src)+":", role)
		}

		return filterAddrExactRole(poolAddress(src), role)
	}

	return genBoolean(src, depth, func(d int) *commonpb.QueryFilter { return genAccountFilterFree(src, d) })
}

// txFilterSeeds carries committed-state samples the transaction filter
// generator aims at, so index-backed leaves hit live data instead of always
// missing: committed references and learned date stamps. Sampled under the
// checker's lock (sampleTxFilterSeeds) — the generator itself runs outside it.
type txFilterSeeds struct {
	refs   []string
	stamps []uint64
	fields []fieldSeed
}

// sampleTxFilterSeeds snapshots up to a handful of committed references and
// known date stamps of the ledger. Acquires c.mu.
func (c *Checker) sampleTxFilterSeeds(src *generation.Source, ledger string) txFilterSeeds {
	c.mu.Lock()
	defer c.mu.Unlock()

	return txFilterSeedsOf(src, c.modelState.Ledger(ledger))
}

// txFilterSeedsOf is the lock-free core of sampleTxFilterSeeds, for callers
// that already hold a committed state snapshot (the bulk generator).
func txFilterSeedsOf(src *generation.Source, ls oracle.LedgerState) txFilterSeeds {
	var seeds txFilterSeeds

	for ref := range ls.TxByRef().All() {
		seeds.refs = append(seeds.refs, ref)
		if len(seeds.refs) == 4 {
			break
		}
	}

	txs := ls.Txs()
	for range 4 {
		if txs.Len() == 0 {
			break
		}

		rec := txs.Get(src.Intn(txs.Len()))
		for _, ts := range []*commonpb.Timestamp{rec.Timestamp(), rec.InsertedAt(), rec.RevertedAt()} {
			if ts != nil {
				seeds.stamps = append(seeds.stamps, ts.GetData())
			}
		}
	}

	seeds.fields = sampleFieldSeeds(ls, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS)

	return seeds
}

// genTransactionFilter rolls a query filter for ListTransactions. Sequential
// rolls try an undeclared-field probe (1/8), a kind-mismatch probe (1/12), a
// target-invalid condition (1/16), then the no-filter universe (1/4). These
// nominal weights apply only after earlier rolls miss. The remaining pool gives
// indexed metadata/tx-builtin filters twice the weight of the index-free grammar,
// which needs no index and so proves nothing about the indexed surface.
func genTransactionFilter(src *generation.Source, seeds txFilterSeeds) *commonpb.QueryFilter {
	switch {
	case oneIn(src, 8):
		// A Field leaf on an UNDECLARED key: the index-not-found probe.
		return filterMetaExists("undeclared-" + metaKey(src))
	case oneIn(src, 12):
		// A bare kind-mismatched Field leaf: the FILTER_COMPILATION probe.
		if f := genMismatchedFieldLeaf(src, seeds.fields); f != nil {
			return f
		}

		return filterMetaExists(metaKey(src))
	case oneIn(src, 16):
		// Target-invalid probe: an accounts-only condition, rejected on transactions.
		return filterHasAsset("USD", 2)
	case generation.Choice(src, []uint8{0, 1, 2, 3}) == 0:
		return nil // top-level universe (no filter)
	case generation.Choice(src, []uint8{0, 1, 2}) != 0:
		return genTransactionFilterIndexed(src, seeds, 0)
	default:
		return genTransactionFilterFree(src, 0)
	}
}

// genTransactionFilterIndexed rolls a transactions filter whose leaves include
// the index-backed tx builtins — reference, the three date fields and the three
// address roles — mixed with the index-free leaves. Each branch is weighted by
// how many distinct indexes it can need, so a family of three shares no less
// pressure than a single index does. Unlike has-asset on accounts, every tx leaf
// selects from the same transaction-log universe, so composition needs no
// special casing: the window evaluator handles any boolean of these.
func genTransactionFilterIndexed(src *generation.Source, seeds txFilterSeeds, depth int) *commonpb.QueryFilter {
	if depth >= maxQueryGenDepth || generation.Choice(src, []uint8{0, 1}) == 0 {
		switch generation.Choice(src, []uint8{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}) {
		case 0:
			return filterReference(seedReference(src, seeds))
		case 1, 2, 3:
			return genDateLeaf(src, seeds)
		case 4, 5, 6:
			return genTxAddressLeaf(src)
		case 7, 8:
			if f := genFieldLeaf(src, seeds.fields); f != nil {
				return f
			}

			return genTransactionFilterFree(src, depth)
		default:
			return genTransactionFilterFree(src, depth)
		}
	}

	return genBoolean(src, depth, func(d int) *commonpb.QueryFilter { return genTransactionFilterIndexed(src, seeds, d) })
}

// genTxAddressLeaf rolls an address leaf for the transactions target: a pool
// address (exact or cut to a prefix), or an unmatchable prefix, under a random
// role. Pool addresses re-target heavily, so exact and prefix variants both
// straddle live account→tx rows.
func genTxAddressLeaf(src *generation.Source) *commonpb.QueryFilter {
	roles := []commonpb.AddressRole{
		commonpb.AddressRole_ADDRESS_ROLE_ANY,
		commonpb.AddressRole_ADDRESS_ROLE_SOURCE,
		commonpb.AddressRole_ADDRESS_ROLE_DESTINATION,
	}
	role := roles[int(generation.Choice(src, []uint8{0, 1, 2}))]

	addr := poolAddress(src)
	switch generation.Choice(src, []uint8{0, 1, 2, 3}) {
	case 0:
		return filterAddrExactRole(addr, role)
	case 1:
		return filterAddrExactRole("world", role)
	case 2:
		// The "t-N:" one-type prefix; ":"-terminated so it cannot over-match.
		return filterAddrPrefixRole(addr[:strings.IndexByte(addr, ':')+1], role)
	default:
		if oneIn(src, 8) {
			return filterAddrPrefixRole("absent:", role)
		}

		return filterAddrPrefixRole("t-", role)
	}
}

// seedReference picks a committed reference most of the time, a miss otherwise
// (an unknown reference, or the empty string — never indexed, matches nothing).
func seedReference(src *generation.Source, seeds txFilterSeeds) string {
	switch {
	case len(seeds.refs) > 0 && !oneIn(src, 4):
		return seeds.refs[src.Intn(len(seeds.refs))]
	case oneIn(src, 8):
		return ""
	default:
		return "t-ref:absent"
	}
}

// genDateLeaf rolls a range condition on one of the three date builtins,
// bounded by committed stamps so it actually straddles live records: two seed
// stamps as [min, max] (single-sided or exclusive variants occasionally), or
// unconstrained bounds when the ledger has no known stamps yet.
func genDateLeaf(src *generation.Source, seeds txFilterSeeds) *commonpb.QueryFilter {
	fields := []commonpb.TransactionBuiltinIndex{
		commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP,
		commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT,
		commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT,
	}
	field := fields[int(generation.Choice(src, []uint8{0, 1, 2}))]

	pick := func() uint64 {
		if len(seeds.stamps) == 0 {
			return src.Uint64Range(0, 1024-1)
		}

		return seeds.stamps[src.Intn(len(seeds.stamps))]
	}

	a, b := pick(), pick()
	if a > b {
		a, b = b, a
	}

	f := filterDateRange(field, a, b)
	rollOpenOrExclusive(src, f.GetBuiltinUint().GetCond())

	return f
}

// rollOpenOrExclusive opens each side of a two-sided range one time in four
// and otherwise makes it exclusive one time in four.
func rollOpenOrExclusive(src *generation.Source, cond *commonpb.UintCondition) {
	if oneIn(src, 4) {
		cond.Min = nil
	} else {
		cond.MinExclusive = oneIn(src, 4)
		if oneIn(src, 16) {
			cond.Min = uintExtremum(src)
		}
	}

	if oneIn(src, 4) {
		cond.Max = nil
	} else {
		cond.MaxExclusive = oneIn(src, 4)
		if oneIn(src, 16) {
			cond.Max = uintExtremum(src)
		}
	}
}

// uintExtremum returns 0 or MaxUint64, the two values where the server's
// half-open [min, max+1) normalisation has nowhere to go: `> MaxUint64` collapses
// to the empty range and `<= MaxUint64` drops the bound entirely, while `< 0` is
// empty and `>= 0` is no bound at all (see resolveUintBounds, applyMinExclusiveUint
// and applyMaxInclusiveUint).
func uintExtremum(src *generation.Source) *uint64 {
	v := uint64(math.MaxUint64)
	if oneIn(src, 2) {
		v = 0
	}

	return &v
}

// genTransactionFilterFree rolls a non-nil index-free transactions filter: a
// reverted or tx-id-range leaf, or a boolean composition of the same. Like the
// accounts variant it never returns nil.
func genTransactionFilterFree(src *generation.Source, depth int) *commonpb.QueryFilter {
	if depth >= maxQueryGenDepth || generation.Choice(src, []uint8{0, 1}) == 0 {
		switch generation.Choice(src, []uint8{0, 1, 2}) {
		case 0:
			return filterReverted(true)
		case 1:
			return filterReverted(false)
		default:
			lo := src.Uint64Range(0, 256-1)
			f := filterTxIDRange(lo, lo+src.Uint64Range(0, 256-1))
			rollOpenOrExclusive(src, f.GetBuiltinUint().GetCond())

			return f
		}
	}

	return genBoolean(src, depth, func(d int) *commonpb.QueryFilter { return genTransactionFilterFree(src, d) })
}

// genBoolean wraps one to three (And/Or) or one (Not) recursively-generated
// children in a boolean combinator. gen never returns nil, so no combinator
// carries a nil child (which would marshal as an empty condition the compiler
// rejects).
func genBoolean(src *generation.Source, depth int, gen func(int) *commonpb.QueryFilter) *commonpb.QueryFilter {
	switch generation.Choice(src, []uint8{0, 1, 2}) {
	case 0:
		return filterAnd(genChildren(src, depth, gen)...)
	case 1:
		return filterOr(genChildren(src, depth, gen)...)
	default:
		return filterNot(gen(depth + 1))
	}
}

// genChildren rolls the operands of an And/Or: usually two, sometimes none,
// one or three, so the empty combinator (an And is the universe, an Or is
// empty), the compiler's single-child pass-through and its n-ary merge all run.
func genChildren(src *generation.Source, depth int, gen func(int) *commonpb.QueryFilter) []*commonpb.QueryFilter {
	n := int(generation.Choice(src, []uint8{0, 1, 2, 2, 3}))
	children := make([]*commonpb.QueryFilter, 0, n)
	for range n {
		children = append(children, gen(depth+1))
	}

	return children
}

// --- Filter constructors ------------------------------------------------

func filterAddrPrefix(prefix string) *commonpb.QueryFilter {
	return filterAddrPrefixRole(prefix, commonpb.AddressRole_ADDRESS_ROLE_ANY)
}

func filterAddrPrefixRole(prefix string, role commonpb.AddressRole) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Address{Address: &commonpb.AddressMatch{
		Match: &commonpb.AddressMatch_HardcodedPrefix{HardcodedPrefix: prefix},
		Role:  role,
	}}}
}

func filterAddrExact(addr string) *commonpb.QueryFilter {
	return filterAddrExactRole(addr, commonpb.AddressRole_ADDRESS_ROLE_ANY)
}

func filterAddrExactRole(addr string, role commonpb.AddressRole) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Address{Address: &commonpb.AddressMatch{
		Match: &commonpb.AddressMatch_HardcodedExact{HardcodedExact: addr},
		Role:  role,
	}}}
}

func filterReference(value string) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Reference{Reference: &commonpb.ReferenceCondition{
		Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: value}},
	}}}
}

func filterReverted(value bool) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Reverted{
		Reverted: &commonpb.RevertedCondition{Value: value},
	}}
}

// filterTxIDRange matches transactions with lo <= id <= hi. Both bounds are
// inclusive (no exclusive flags), mirroring resolveUintBounds' [min, max+1).
func filterTxIDRange(lo, hi uint64) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{BuiltinUint: &commonpb.BuiltinUintCondition{
		Field: commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID,
		Cond:  &commonpb.UintCondition{Min: &lo, Max: &hi},
	}}}
}

// filterDateRange matches transactions whose `field` date lies in [lo, hi],
// both bounds inclusive (like filterTxIDRange).
func filterDateRange(field commonpb.TransactionBuiltinIndex, lo, hi uint64) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{BuiltinUint: &commonpb.BuiltinUintCondition{
		Field: field,
		Cond:  &commonpb.UintCondition{Min: &lo, Max: &hi},
	}}}
}

func filterAnd(children ...*commonpb.QueryFilter) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{Filters: children}}}
}

func filterOr(children ...*commonpb.QueryFilter) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{Filters: children}}}
}

func filterNot(child *commonpb.QueryFilter) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{Filter: child}}}
}

// filterMetaExists matches entities that carry metadata key — an existence
// condition, index-backed on both targets. On a declared, indexed key it is a
// result-returning filter; on an undeclared key it is the index-not-found
// probe.
func filterMetaExists(key string) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{
		Field:     &commonpb.FieldRef{Metadata: key},
		Condition: &commonpb.FieldCondition_ExistsCond{ExistsCond: &commonpb.ExistsCondition{}},
	}}}
}

// filterHasAsset matches accounts holding (assetBase, precision). Valid only on
// the ACCOUNTS target, so on transactions it is the target-invalid probe
// (rejected with InvalidArgument before any index check). The values are
// immaterial — rejection happens on target validity, before evaluation.
func filterHasAsset(assetBase string, precision uint32) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_AccountHasAsset{
		AccountHasAsset: &commonpb.AccountHasAssetCondition{AssetBase: assetBase, Precision: precision},
	}}
}

// --- Filter evaluation --------------------------------------------------

// filterNeedsIndex reports whether f contains any condition the server's
// compiler serves from a created index (query.Compile → requireIndexReady): the
// account-by-asset builtin, or any other index-backed leaf (metadata Field,
// Reference, timestamp builtins, address-on-transactions). The index-free
// conditions are universe (nil), address on accounts, reverted, and the tx-id
// builtin. See indexNeeds for the asset/other split the account-query lifecycle
// path keys on.
func filterNeedsIndex(f *commonpb.QueryFilter, target commonpb.QueryTarget) bool {
	asset, other := indexNeeds(f, target)

	return asset || other
}

// neededIndexCanonicals collects the canonical ids of every index the filter
// needs on target — the builtin transaction indexes, the account-by-asset and
// balance indexes, per-(target, key) metadata indexes — plus a sentinel for any
// index-backed leaf whose index the workload never creates. The sentinel is never in the
// model's index set, so those filters always predict rejection. The set drives
// the per-index lifecycle validation (validateIndexedTransactionQuery /
// validateIndexedAccountQuery); empty means the filter is index-free and
// validates exactly. Target-invalid leaves classify like their home target —
// callers consult filterInvalidForTarget first, mirroring the compiler's
// check order.
func neededIndexCanonicals(f *commonpb.QueryFilter, target commonpb.QueryTarget, out map[string]struct{}) {
	visitLeaves(f, func(leaf *commonpb.QueryFilter) {
		switch x := leaf.GetFilter().(type) {
		case nil:
			// No condition, no index.
		case *commonpb.QueryFilter_Field:
			out[metadataCanonical(target, x.Field.GetField().GetMetadata())] = struct{}{}
		case *commonpb.QueryFilter_AccountHasAsset:
			out[assetIndexCanonical] = struct{}{}
		case *commonpb.QueryFilter_AccountBalance:
			out[balanceIndexCanonical] = struct{}{}
		case *commonpb.QueryFilter_Reference:
			out[txBuiltinCanonical(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE)] = struct{}{}
		case *commonpb.QueryFilter_Address:
			// Index-free on accounts (existence scan); the account→tx mapping
			// index on transactions.
			if target == commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS {
				out[txBuiltinCanonical(addressRoleBuiltin(x.Address.GetRole()))] = struct{}{}
			}
		case *commonpb.QueryFilter_BuiltinUint:
			if x.BuiltinUint.GetField() != commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID {
				out[txBuiltinCanonical(x.BuiltinUint.GetField())] = struct{}{}
			}
		case *commonpb.QueryFilter_Reverted:
			// index-free
		default:
			// Log conditions and future leaves: index-backed, never built here.
			out[neverBuiltIndexCanonical] = struct{}{}
		}
	})
}

// neverBuiltIndexCanonical is the sentinel canonical for index-backed leaves
// the workload never builds an index for. It never appears in the model's index
// set, so IndexState reports it absent — a rejection is always legal, results
// never are.
const neverBuiltIndexCanonical = "workload:never-built"

// indexNeeds classifies f's index requirements into two buckets: `asset` is set
// if any leaf needs the account-by-asset builtin (an AccountHasAsset condition),
// `other` if any leaf needs a different index (metadata Field, Reference, a
// timestamp builtin, address-on-transactions). A filter is asset-only — its
// outcome governed by the account-by-asset lifecycle — iff asset && !other; the
// driver creates only that index, so any `other` need means a missing index and
// a rejected compile regardless. Combinators OR their children's needs; the
// compiler fails the whole query on the first missing index, so a single
// index-backed leaf anywhere sets the whole tree's need.
func indexNeeds(f *commonpb.QueryFilter, target commonpb.QueryTarget) (asset, other bool) {
	n := foldFilter(f, filterFold[indexNeed]{
		and: unionNeeds,
		or:  unionNeeds,
		not: identity[indexNeed],
		leaf: func(leaf *commonpb.QueryFilter) indexNeed {
			switch x := leaf.GetFilter().(type) {
			case nil:
				return indexNeed{}
			case *commonpb.QueryFilter_AccountHasAsset:
				return indexNeed{asset: true}
			case *commonpb.QueryFilter_Reverted:
				return indexNeed{}
			case *commonpb.QueryFilter_Address:
				// Index-free on accounts; on transactions it needs the account→tx index.
				return indexNeed{other: target == commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS}
			case *commonpb.QueryFilter_BuiltinUint:
				// Only the id builtin scans the always-present Pebble tx keyspace; the
				// timestamp/inserted_at/reverted_at builtins need an index.
				return indexNeed{other: x.BuiltinUint.GetField() != commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID}
			default:
				// Field, Reference, AccountBalance, log conditions —
				// index-backed, non-asset.
				return indexNeed{other: true}
			}
		},
	})

	return n.asset, n.other
}

type indexNeed struct {
	asset, other bool
}

func unionNeeds(children []indexNeed) indexNeed {
	var n indexNeed
	for _, c := range children {
		n.asset, n.other = n.asset || c.asset, n.other || c.other
	}

	return n
}

// filterInvalidForTarget reports whether f carries any condition the server's
// per-target validity table rejects (rejectInvalidCondition → InvalidArgument) —
// e.g. reverted / tx-id on accounts, or account-has-asset on transactions. It
// reuses the exact commonpb functions the compiler consults, so the model's
// verdict cannot drift from the server's; every node is checked, combinators
// included (mirroring the compiler's per-node check). The server checks
// validity before index availability, so callers must consult this before
// filterNeedsIndex.
func filterInvalidForTarget(f *commonpb.QueryFilter, target commonpb.QueryTarget) bool {
	invalidKind := func(kind commonpb.ConditionKind) bool {
		return !commonpb.ConditionValidForTarget(target, kind)
	}

	return foldFilter(f, filterFold[bool]{
		and: func(children []bool) bool { return invalidKind(commonpb.ConditionKindAnd) || anyOf(children) },
		or:  func(children []bool) bool { return invalidKind(commonpb.ConditionKindOr) || anyOf(children) },
		not: func(child bool) bool { return invalidKind(commonpb.ConditionKindNot) || child },
		leaf: func(leaf *commonpb.QueryFilter) bool {
			return leaf.GetFilter() != nil && invalidKind(commonpb.ConditionKindOf(leaf))
		},
	})
}

// matchAccountFilter evaluates an accounts filter against one current account
// of ls (see matchAccountFilterIn).
func matchAccountFilter(ls oracle.LedgerState, f *commonpb.QueryFilter, addr string) bool {
	return matchAccountFilterIn(ls, f, addr, true)
}

// matchAccountFilterIn evaluates an accounts filter against one address.
// inUniverse says whether addr is a current account — one the server's account
// scan yields. Every arm but has-asset and balance selects from that scan: the
// universe (a nil node, an empty And), an address leaf, a metadata leaf, and
// the complement a Not takes. Has-asset and balance read their indexes, whose
// members hold a volume cell and are therefore current accounts too. An empty
// Or matches nothing.
func matchAccountFilterIn(ls oracle.LedgerState, f *commonpb.QueryFilter, addr string, inUniverse bool) bool {
	return foldFilter(f, filterFold[bool]{
		and: func(children []bool) bool { return (len(children) > 0 || inUniverse) && allOf(children) },
		or:  anyOf,
		not: func(child bool) bool { return inUniverse && !child },
		leaf: func(leaf *commonpb.QueryFilter) bool {
			switch x := leaf.GetFilter().(type) {
			case nil:
				return inUniverse
			case *commonpb.QueryFilter_Address:
				switch m := x.Address.GetMatch().(type) {
				case *commonpb.AddressMatch_HardcodedPrefix:
					return inUniverse && strings.HasPrefix(addr, m.HardcodedPrefix)
				case *commonpb.AddressMatch_HardcodedExact:
					return inUniverse && addr == m.HardcodedExact
				}

				return false
			case *commonpb.QueryFilter_AccountHasAsset:
				return accountHasAsset(ls, addr, x.AccountHasAsset.GetAssetBase(), x.AccountHasAsset.GetPrecision())
			case *commonpb.QueryFilter_AccountBalance:
				return accountBalanceMatches(ls, addr, x.AccountBalance)
			case *commonpb.QueryFilter_Field:
				return inUniverse && matchFieldCondition(ls.AccountFieldTypes(), func(key string) (*commonpb.MetadataValue, bool) {
					v, ok := ls.Metadata().Get(oracle.MetaKey{Address: addr, Key: key})

					return v, ok
				}, x.Field)
			default:
				return false
			}
		},
	})
}

// matchTxFilter evaluates f on rec three-valued: known=false means the leaf
// verdict hinges on a server stamp the model has not learned yet (a date field
// of a bulk still in flight — see oracle.LearnTxStamps). Booleans propagate
// unknowns Kleene-style: a decided AND/OR short-circuits, an undecided one
// stays unknown. Window construction turns unknown rows into optional ones.
func matchTxFilter(ls oracle.LedgerState, f *commonpb.QueryFilter, rec txRecordView) (match, known bool) {
	v := foldFilter(f, filterFold[kleene]{
		and: kleeneAnd,
		or:  kleeneOr,
		not: kleeneNot,
		leaf: func(leaf *commonpb.QueryFilter) kleene {
			switch x := leaf.GetFilter().(type) {
			case nil:
				return kleene{match: true, known: true}
			case *commonpb.QueryFilter_Reverted:
				return kleene{match: rec.Reverted() == x.Reverted.GetValue(), known: true}
			case *commonpb.QueryFilter_Reference:
				// Exact match on the null-terminated txref key; empty references are
				// never written to the index, so they can never match.
				return kleene{match: rec.Reference() != "" && rec.Reference() == x.Reference.GetCond().GetHardcoded(), known: true}
			case *commonpb.QueryFilter_Address:
				return kleene{match: matchTxAddress(ls, x.Address, rec), known: true}
			case *commonpb.QueryFilter_Field:
				return kleene{match: matchFieldCondition(ls.TransactionFieldTypes(), func(key string) (*commonpb.MetadataValue, bool) {
					v, ok := rec.Metadata()[key]

					return v, ok
				}, x.Field), known: true}
			case *commonpb.QueryFilter_BuiltinUint:
				m, k := matchTxBuiltinUint(x.BuiltinUint, rec)

				return kleene{match: m, known: k}
			default:
				return kleene{match: false, known: true}
			}
		},
	})

	return v.match, v.known
}

// matchTxAddress evaluates a TRANSACTIONS address leaf from historical role
// memberships. Exact matches remain reachable after an account purge; prefix
// matches first enumerate the current merged volume/metadata account universe.
func matchTxAddress(ls oracle.LedgerState, am *commonpb.AddressMatch, rec txRecordView) bool {
	var roleMask uint8
	switch am.GetRole() {
	case commonpb.AddressRole_ADDRESS_ROLE_SOURCE:
		roleMask = oracle.AddrIndexedSource
	case commonpb.AddressRole_ADDRESS_ROLE_DESTINATION:
		roleMask = oracle.AddrIndexedDestination
	default:
		roleMask = oracle.AddrIndexedSource | oracle.AddrIndexedDestination
	}

	for addr, bits := range rec.IndexedAddrs() {
		if bits&roleMask == 0 {
			continue
		}

		switch m := am.GetMatch().(type) {
		case *commonpb.AddressMatch_HardcodedPrefix:
			if !strings.HasPrefix(addr, m.HardcodedPrefix) {
				continue
			}
		case *commonpb.AddressMatch_HardcodedExact:
			if addr == m.HardcodedExact {
				return true
			}

			continue
		default:
			continue // param matches are not generated
		}

		if ls.HasAccount(addr) {
			return true
		}
	}

	return false
}

// matchTxBuiltinUint evaluates a transaction builtin-uint leaf. The date
// builtins read the record's (possibly learned) server stamps; a still-unknown
// stamp is an unknown verdict, not a miss — the record may well be in the
// server's index.
func matchTxBuiltinUint(cond *commonpb.BuiltinUintCondition, rec txRecordView) (match, known bool) {
	switch cond.GetField() {
	case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID:
		return matchUintBounds(cond.GetCond(), rec.Id()), true
	case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP:
		if rec.Timestamp() == nil {
			return false, false
		}

		return matchUintBounds(cond.GetCond(), rec.Timestamp().GetData()), true
	case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT:
		if rec.InsertedAt() == nil {
			return false, false
		}

		return matchUintBounds(cond.GetCond(), rec.InsertedAt().GetData()), true
	case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT:
		// Only reverted originals carry an rvat row. An un-reverted record is a
		// known miss; a reverted one with an unlearned revert stamp is unknown.
		if !rec.Reverted() {
			return false, true
		}
		if rec.RevertedAt() == nil {
			return false, false
		}

		return matchUintBounds(cond.GetCond(), rec.RevertedAt().GetData()), true
	default:
		return false, true
	}
}

// --- helpers ------------------------------------------------------------

func reverseStrings(s []string) {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
}

func joinUint64(s []uint64) string {
	parts := make([]string, len(s))
	for i, v := range s {
		parts[i] = strconv.FormatUint(v, 10)
	}

	return strings.Join(parts, ",")
}

// describeFilter renders a filter as a compact prefix expression for assertion
// details and debug logs.
func describeFilter(f *commonpb.QueryFilter) string {
	return foldFilter(f, filterFold[string]{
		and: func(children []string) string { return "and(" + strings.Join(children, ",") + ")" },
		or:  func(children []string) string { return "or(" + strings.Join(children, ",") + ")" },
		not: func(child string) string { return "not(" + child + ")" },
		leaf: func(leaf *commonpb.QueryFilter) string {
			switch x := leaf.GetFilter().(type) {
			case nil:
				return "*"
			case *commonpb.QueryFilter_Address:
				role := ""
				switch x.Address.GetRole() {
				case commonpb.AddressRole_ADDRESS_ROLE_SOURCE:
					role = "/src"
				case commonpb.AddressRole_ADDRESS_ROLE_DESTINATION:
					role = "/dst"
				}

				switch m := x.Address.GetMatch().(type) {
				case *commonpb.AddressMatch_HardcodedPrefix:
					return "addr^" + m.HardcodedPrefix + role
				case *commonpb.AddressMatch_HardcodedExact:
					return "addr=" + m.HardcodedExact + role
				}

				return "addr?"
			case *commonpb.QueryFilter_Reverted:
				return "reverted=" + strconv.FormatBool(x.Reverted.GetValue())
			case *commonpb.QueryFilter_Reference:
				return "ref=" + x.Reference.GetCond().GetHardcoded()
			case *commonpb.QueryFilter_BuiltinUint:
				return describeBuiltinUint(x.BuiltinUint)
			case *commonpb.QueryFilter_Field:
				return "field:" + x.Field.GetField().GetMetadata() + describeFieldCondition(x.Field)
			case *commonpb.QueryFilter_AccountHasAsset:
				return "hasAsset:" + x.AccountHasAsset.GetAssetBase() + "/" + strconv.FormatUint(uint64(x.AccountHasAsset.GetPrecision()), 10)
			case *commonpb.QueryFilter_AccountBalance:
				return describeBalance(x.AccountBalance)
			case *commonpb.QueryFilter_Ledger:
				return "ledger=" + x.Ledger.GetCond().GetHardcoded()
			case *commonpb.QueryFilter_LogId:
				return "logId" + describeUintBounds(x.LogId.GetCond())
			case *commonpb.QueryFilter_LogBuiltinUint:
				return "logDate" + describeUintBounds(x.LogBuiltinUint.GetCond())
			case *commonpb.QueryFilter_Audit:
				field := "audit:" + strings.TrimPrefix(x.Audit.GetField().String(), "AUDIT_FIELD_")
				if uc := x.Audit.GetUintCond(); uc != nil {
					return field + describeUintBounds(uc)
				}

				if p, isPrefix := x.Audit.GetCondition().(*commonpb.AuditCondition_StringPrefix); isPrefix {
					return field + "^=" + p.StringPrefix
				}

				if param := x.Audit.GetStringCond().GetParam(); param != "" {
					return field + "=$" + param
				}

				return field + "=" + x.Audit.GetStringCond().GetHardcoded()
			default:
				return "?"
			}
		},
	})
}

// describeBuiltinUint renders a builtin-uint leaf: the field's short name and
// its bounds, exclusive bounds parenthesized, absent ones as "_".
func describeBuiltinUint(c *commonpb.BuiltinUintCondition) string {
	name := map[commonpb.TransactionBuiltinIndex]string{
		commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID:          "id",
		commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP:   "ts",
		commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT: "iat",
		commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT: "rvat",
	}[c.GetField()]
	if name == "" {
		name = c.GetField().String()
	}

	return name + describeUintBounds(c.GetCond())
}

// describeUintBounds renders a uint range, exclusive bounds parenthesized and
// absent ones as "_". A finding must be diagnosable from its details alone, so
// every generated leaf renders its bounds.
func describeUintBounds(cond *commonpb.UintCondition) string {
	if cond == nil {
		return "[nil]"
	}

	lo, hi := "_", "_"
	if cond.Min != nil {
		lo = strconv.FormatUint(cond.GetMin(), 10)
		if cond.GetMinExclusive() {
			lo = "(" + lo
		}
	}

	if cond.Max != nil {
		hi = strconv.FormatUint(cond.GetMax(), 10)
		if cond.GetMaxExclusive() {
			hi += ")"
		}
	}

	return "[" + lo + "," + hi + "]"
}

// describeFieldCondition renders a Field leaf's condition — the bounds are
// what a retype-window finding needs to be diagnosable from its details alone
// (which coercions the serving types apply to them decides the verdict).
func describeFieldCondition(fc *commonpb.FieldCondition) string {
	switch c := fc.GetCondition().(type) {
	case *commonpb.FieldCondition_ExistsCond:
		if c.ExistsCond.GetIncludeNull() {
			return "?exists+null"
		}

		return "?exists"
	case *commonpb.FieldCondition_StringCond:
		return "=" + strconv.Quote(c.StringCond.GetHardcoded())
	case *commonpb.FieldCondition_BoolCond:
		return "=" + strconv.FormatBool(c.BoolCond.GetHardcoded())
	case *commonpb.FieldCondition_IntCond:
		ic := c.IntCond

		// min/max are proto3 optional: renderBound needs the pointer to tell an
		// unset bound ("_") from a zero one.
		//nolint:protogetter
		return "[" + renderBound(ic.Min, ic.GetMinExclusive(), false) + "," + renderBound(ic.Max, ic.GetMaxExclusive(), true) + "]"
	case *commonpb.FieldCondition_UintCond:
		uc := c.UintCond

		//nolint:protogetter // see describeFieldCondition's IntCond case
		return "u[" + renderBound(uc.Min, uc.GetMinExclusive(), false) + "," + renderBound(uc.Max, uc.GetMaxExclusive(), true) + "]"
	default:
		return "?"
	}
}
