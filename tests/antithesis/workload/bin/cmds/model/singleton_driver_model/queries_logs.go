package main

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// LOGS is the only target whose universe comes from the read index rather than
// the main store, so it is the one shape that is always owed cross-store
// alignment (query.AlignmentOwed). Nothing else in the driver reaches it.
//
// Two of the three LOGS-valid leaves need no index: the ledger name and the
// ledger-local log id. The third, the log date, is served from an opt-in
// builtin index, so a filter carrying one is owed whatever that index's
// lifecycle in the model allows — a page or a not-ready refusal
// (neededLogIndexes, validateLogQuery).

// genLogFilter builds a filter over the conditions valid on LOGS: ledger name,
// log id range, and the boolean combinators. Returns nil for the unfiltered
// case, which exercises the universe scan itself.
func genLogFilter(src *generation.Source, ledger string, dates []uint64, depth int) *commonpb.QueryFilter {
	if depth >= 2 || oneIn(src, 3) {
		return genLogLeaf(src, ledger, dates)
	}

	return genBoolean(src, depth, func(d int) *commonpb.QueryFilter { return genLogFilter(src, ledger, dates, d) })
}

// genLogLeaf picks one LOGS-valid leaf. Bounds straddle the populated range so
// empty, partial and total windows all occur.
func genLogLeaf(src *generation.Source, ledger string, dates []uint64) *commonpb.QueryFilter {
	switch generation.Choice(src, []uint8{0, 1, 2}) {
	case 0:
		name := ledger
		if oneIn(src, 4) {
			name = "no-such-ledger"
		}

		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Ledger{
			Ledger: &commonpb.LedgerCondition{
				Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: name}},
			},
		}}
	case 1:
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{
			LogId: &commonpb.LogIdCondition{Cond: genLogUintCond(src)},
		}}
	default:
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogBuiltinUint{
			LogBuiltinUint: &commonpb.LogBuiltinUintCondition{
				Field: commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE,
				Cond:  genLogDateCond(src, dates),
			},
		}}
	}
}

func genLogUintCond(src *generation.Source) *commonpb.UintCondition {
	cond := &commonpb.UintCondition{}

	if oneIn(src, 2) {
		lower := src.Uint64Range(0, 32-1)
		cond.Min = &lower
		cond.MinExclusive = oneIn(src, 2)
	}

	if oneIn(src, 2) {
		upper := 8 + src.Uint64Range(0, 64-1)
		cond.Max = &upper
		cond.MaxExclusive = oneIn(src, 2)
	}

	return cond
}

// genLogDateCond rolls date bounds on the learned-date scale. A log date is a
// wall-clock microsecond count, so bounds drawn from the small numeric range
// the id conditions use would put every date on one side and the window would
// be total or empty; sampling a served date and jittering around it makes the
// partial windows the date index is read for. With no date learned yet the
// bounds stay unset and the leaf is the trivial match.
func genLogDateCond(src *generation.Source, dates []uint64) *commonpb.UintCondition {
	cond := &commonpb.UintCondition{}
	if len(dates) == 0 {
		return cond
	}

	const jitterMicros = 1000

	pick := func() uint64 {
		d := dates[src.Uint64Range(0, uint64(len(dates))-1)]
		offset := src.Uint64Range(0, (2*jitterMicros+1)-1)

		if offset > d {
			return 0
		}

		return d + offset - jitterMicros
	}

	if oneIn(src, 2) {
		lo := pick()
		cond.Min = &lo
		cond.MinExclusive = oneIn(src, 2)
	}

	if cond.Min == nil || oneIn(src, 2) {
		hi := pick()
		cond.Max = &hi
		cond.MaxExclusive = oneIn(src, 2)
	}

	return cond
}

// hasDateLeaf reports whether the filter reads the log date, which is served
// only when the log-date builtin index exists.
func hasDateLeaf(f *commonpb.QueryFilter) bool {
	return anyLeaf(f, func(leaf *commonpb.QueryFilter) bool {
		_, ok := leaf.GetFilter().(*commonpb.QueryFilter_LogBuiltinUint)

		return ok
	})
}

// logDateIndexID is the opt-in builtin index the log date is served from.
// logDateIndexCanonical is its stable map key in the model's index set.
func logDateIndexID() *commonpb.IndexID {
	return indexes.LogBuiltinID(commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE)
}

var logDateIndexCanonical = indexes.Canonical(logDateIndexID())

// neededLogIndexes returns the canonical IDs of the indexes a LOGS filter
// needs the compiler to find ready. The model owns whether each one exists:
// the outcome the server owes — a page or a not-ready refusal — follows from
// the index's lifecycle in every candidate base, exactly as on the accounts
// and transactions paths.
func neededLogIndexes(f *commonpb.QueryFilter) map[string]struct{} {
	if !hasDateLeaf(f) {
		return nil
	}

	return map[string]struct{}{logDateIndexCanonical: {}}
}

// matchLogFilter evaluates a LOGS filter against one modelled log, three-valued
// (see kleene). date is the server-assigned value learned at commit; it is nil
// for a log whose response this base has not folded yet — a candidate base that
// applied an observed-but-undrained bulk holds exactly such logs — so a date
// leaf reading it is undecided, and the row becomes optional in the predicted
// window rather than absent from it.
func matchLogFilter(ledger string, id uint64, date *commonpb.Timestamp, f *commonpb.QueryFilter) (match, known bool) {
	v := foldFilter(f, filterFold[kleene]{
		and: kleeneAnd,
		or:  kleeneOr,
		not: kleeneNot,
		leaf: func(leaf *commonpb.QueryFilter) kleene {
			switch t := leaf.GetFilter().(type) {
			case nil:
				return kleene{match: true, known: true}
			case *commonpb.QueryFilter_Ledger:
				return kleene{match: ledger == t.Ledger.GetCond().GetHardcoded(), known: true}
			case *commonpb.QueryFilter_LogId:
				return kleene{match: matchUintBounds(t.LogId.GetCond(), id), known: true}
			case *commonpb.QueryFilter_LogBuiltinUint:
				if date == nil {
					return kleene{known: false}
				}

				return kleene{match: matchUintBounds(t.LogBuiltinUint.GetCond(), date.GetData()), known: true}
			default:
				// Every LOGS-valid condition is handled above; anything else means
				// the generator and the matcher have drifted apart.
				panic("model: unmatched LOGS condition")
			}
		},
	})

	return v.match, v.known
}

// logWindowRow is one row a ListLogs page may draw, with the fields the model
// pins on it. required=false marks a log whose date this base has not learned,
// so a date leaf cannot be decided for it: the page may or may not carry it.
type logWindowRow struct {
	id        uint64
	kind      string
	payload   string
	tx        txRecordView
	revertsID uint64
	date      *commonpb.Timestamp
	sequence  uint64
	purged    string
	newKept   string
	ephemeral string
	accounts  string
	required  bool
}

// serverLogRow is one log of a page, reduced to what the model can pin: the
// ledger it belongs to, its per-ledger id, its payload kind, the date the
// server assigned it, its end-of-bulk volume annotations, and whether it
// arrived signed.
type serverLogRow struct {
	ledger    string
	id        uint64
	kind      string
	payload   string
	tx        *commonpb.Transaction
	revertsID uint64
	date      uint64
	hasDate   bool
	sequence  uint64
	purged    string
	newKept   string
	ephemeral string
	accounts  string
	signed    bool
}

// serverLogRows reads a page into comparable rows.
func serverLogRows(logs []*commonpb.Log) []serverLogRow {
	out := make([]serverLogRow, 0, len(logs))

	for _, l := range logs {
		entry := l.GetPayload().GetApply().GetLog()

		tx, revertsID := servedLogTransaction(entry.GetData())

		out = append(out, serverLogRow{
			ledger:    l.GetPayload().GetApply().GetLedgerName(),
			id:        entry.GetId(),
			kind:      serverLogKind(l),
			payload:   oracle.CanonicalServedLogPayload(entry.GetData()),
			tx:        tx,
			revertsID: revertsID,
			date:      entry.GetDate().GetData(),
			hasDate:   entry.GetDate() != nil,
			sequence:  l.GetSequence(),
			purged:    renderServedVolumes(entry.GetPurgedVolumes()),
			newKept:   renderServedVolumes(entry.GetNewKeptVolumes()),
			ephemeral: renderServedVolumes(entry.GetEphemeralVolumes()),
			accounts:  strings.Join(entry.GetPurgedAccounts(), ","),
			signed:    l.GetResponseSignature() != nil,
		})
	}

	return out
}

// servedLogTransaction pulls the transaction a log announces off its payload,
// with the id of the transaction a revert compensates. Nil for the kinds that
// announce none.
func servedLogTransaction(data *commonpb.LedgerLogPayload) (*commonpb.Transaction, uint64) {
	switch {
	case data.GetCreatedTransaction() != nil:
		return data.GetCreatedTransaction().GetTransaction(), 0
	case data.GetRevertedTransaction() != nil:
		rt := data.GetRevertedTransaction()

		return rt.GetRevertTransaction(), rt.GetRevertedTransactionId()
	default:
		return nil, 0
	}
}

// renderServedVolumes names a served annotation list the way the oracle names
// its own (renderTouchedVolumes): "account:asset:color" entries joined by
// commas, verbatim in the order the server sent them, so a mis-sorted or
// duplicated list is a mismatch. The colour segment is always present, empty
// for the uncolored bucket.
func renderServedVolumes(vols []*commonpb.TouchedVolume) string {
	if len(vols) == 0 {
		return ""
	}

	parts := make([]string, 0, len(vols))
	for _, v := range vols {
		parts = append(parts, v.GetAccount()+":"+v.GetAsset()+":"+v.GetColor())
	}

	return strings.Join(parts, ",")
}

// serverLogKind names a log's payload the way the model names it from the
// request that produced it (oracle logKindOf), so the two are comparable.
func serverLogKind(l *commonpb.Log) string {
	switch d := l.GetPayload().GetApply().GetLog().GetData(); {
	case d.GetOrderSkipped() != nil:
		return "order_skipped"
	case d.GetUpdatedDefaultEnforcementMode() != nil:
		return "updated_default_enforcement_mode"
	case d.GetCreatedTransaction() != nil:
		return "created_transaction"
	case d.GetAccountMetadataUpdated() != nil:
		return "account_metadata_updated"
	case d.GetRevertedTransaction() != nil:
		return "reverted_transaction"
	case d.GetSavedMetadata() != nil:
		return "saved_metadata"
	case d.GetDeletedMetadata() != nil:
		return "deleted_metadata"
	case d.GetSetMetadataFieldType() != nil:
		return "set_metadata_field_type"
	case d.GetRemovedMetadataFieldType() != nil:
		return "removed_metadata_field_type"
	case d.GetCreateIndex() != nil:
		return "create_index"
	case d.GetDropIndex() != nil:
		return "drop_index"
	case d.GetAddedAccountType() != nil:
		return "added_account_type"
	case d.GetRemovedAccountType() != nil:
		return "removed_account_type"
	default:
		return "other"
	}
}

// logWindowRows is the ordered, cursor-filtered, UNTRUNCATED row sequence a
// ListLogs page draws from: ascending by id with the cursor as an exclusive
// lower bound, or descending with it as an exclusive upper bound when reverse.
// Truncation is logWindowMatches' job: optional rows may or may not consume
// page slots, so a fixed prefix cut would be wrong.
func logWindowRows(ls oracle.LedgerState, ledger string, filter *commonpb.QueryFilter, afterSeq uint64, reverse bool) []logWindowRow {
	var rows []logWindowRow

	all := ls.LogRows()
	if reverse {
		all = slices.Clone(all)
		slices.Reverse(all)
	}

	for _, row := range all {
		if afterSeq > 0 && (!reverse && row.ID <= afterSeq || reverse && row.ID >= afterSeq) {
			continue
		}

		match, known := matchLogFilter(ledger, row.ID, row.Date, filter)
		if known && !match {
			continue
		}

		rows = append(rows, logWindowRowOf(ls, row, known))
	}

	return rows
}

// logWindowRowOf is one committed log as a comparable row of its base.
func logWindowRowOf(ls oracle.LedgerState, row oracle.LogRow, required bool) logWindowRow {
	return logWindowRow{
		id: row.ID, kind: row.Kind, payload: row.Payload,
		tx: modelTxForLog(ls, row.TxID), revertsID: revertedIDForLog(ls, row),
		date: row.Date, sequence: row.Sequence,
		purged: row.PurgedVolumes, newKept: row.NewKeptVolumes, ephemeral: row.EphemeralVolumes,
		accounts: row.PurgedAccounts, required: required,
	}
}

// modelTxForLog resolves the transaction a log announces, nil when the log
// announces none or the id is past this base's frontier.
func modelTxForLog(ls oracle.LedgerState, txID uint64) txRecordView {
	txs := ls.Txs()
	index, ok := modelTxIndex(txID, txs.Len())
	if !ok {
		return nil
	}

	return txs.Get(index)
}

// revertedIDForLog names the transaction a revert log compensates, which the
// model holds on the revert's own record.
func revertedIDForLog(ls oracle.LedgerState, row oracle.LogRow) uint64 {
	tx := modelTxForLog(ls, row.TxID)
	if tx == nil {
		return 0
	}

	return tx.RevertsTransaction()
}

// logWindowMatches reports whether the page is exactly a legal window over the
// candidate's row sequence: required rows appear in order, optional rows may,
// nothing else does, and a required row may only be missing past a full
// (truncated) page.
func logWindowMatches(ls oracle.LedgerState, ledger string, filter *commonpb.QueryFilter, afterSeq uint64, reverse bool, pageSize int, page []serverLogRow, next string) bool {
	rows := logWindowRows(ls, ledger, filter, afterSeq, reverse)
	if !logRowsMatch(ledger, rows, pageSize, page) {
		return false
	}

	return nextCursorLegal(next, logRowsLeftoverMore(rows, page), lastLogKey(page), len(page), pageSize)
}

// logRowsLeftoverMore turns the rows a page left behind into the verdict on
// whether a resume cursor was owed: a required row certainly follows, one whose
// date the model has not learned may or may not.
func logRowsLeftoverMore(rows []logWindowRow, page []serverLogRow) cursorMore {
	j, i := 0, 0
	for ; i < len(rows) && j < len(page); i++ {
		if page[j].id == rows[i].id {
			j++
		}
	}

	more := cursorForbidden
	for _, row := range rows[i:] {
		if row.required {
			return cursorRequired
		}

		more = cursorEither
	}

	return more
}

func logRowsMatch(ledger string, rows []logWindowRow, pageSize int, page []serverLogRow) bool {
	if len(page) > pageSize {
		return false
	}

	j := 0

	for _, row := range rows {
		if j == len(page) {
			if len(page) == pageSize {
				return true // full page — the remaining rows were truncated
			}

			if row.required {
				return false // page had room, yet a required row is missing
			}

			continue
		}

		if page[j].id == row.id {
			if !logRowMatches(ledger, row, page[j]) {
				return false
			}

			j++
		} else if row.required {
			return false
		}
	}

	return j == len(page)
}

// lastLogKey is the cursor a logs page implies: the ledger-local id of its last
// row in decimal, empty for a page that showed none. The handler emits the empty
// token for a row carrying no apply payload, which this workload never produces
// — a token missing from a page of apply logs is a finding here.
func lastLogKey(page []serverLogRow) string {
	if len(page) == 0 {
		return ""
	}

	return strconv.FormatUint(page[len(page)-1].id, 10)
}

// logRowMatches compares a served log against the model's record of it, field
// by field. The date is compared once the model has learned it from the commit
// response; before that the row is optional and its date says nothing. Every
// other field the model derives itself, so a mismatch is the server's.
func logRowMatches(ledger string, row logWindowRow, got serverLogRow) bool {
	if got.ledger != ledger || got.kind != row.kind {
		return false
	}

	if row.payload != "" && got.payload != row.payload {
		return false
	}

	// A transaction log carries the whole transaction, and it is the log's own
	// copy: ListTransactions agreeing with the model says nothing about what
	// this payload holds.
	if row.tx != nil {
		if got.tx == nil || !logTxMatches(row.tx, got.tx) || got.revertsID != row.revertsID {
			return false
		}
	} else if got.tx != nil {
		return false
	}

	// The global sequence counts every ledger's logs and the technical entries
	// between them, so the model holds it only for a bulk whose response it
	// folded; before that it says nothing.
	if row.sequence != 0 && got.sequence != row.sequence {
		return false
	}

	// The volume and closed-account annotations are derived, never learned: the
	// model runs the same end-of-bulk partition, so all are pinned exactly — an
	// empty list included.
	if got.purged != row.purged || got.newKept != row.newKept || got.ephemeral != row.ephemeral || got.accounts != row.accounts {
		return false
	}

	if row.date == nil {
		return true
	}

	return got.hasDate && got.date == row.date.GetData()
}

// logTxMatches compares the transaction embedded in a log against the model's
// record of it, over the fields the payload freezes at creation.
//
// The record keeps moving after its log is written — a later revert sets
// reverted, reverted_by and reverted_at, and a metadata save rewrites the
// metadata map — while the log keeps the values it was written with. Only the
// fields that cannot move are compared here; the mutable ones are the
// transaction table's to answer for, through txRecordMatches.
func logTxMatches(rec txRecordView, got *commonpb.Transaction) bool {
	if rec.Id() != got.GetId() || rec.Reference() != got.GetReference() ||
		rec.RevertsTransaction() != got.GetRevertsTransaction() {
		return false
	}

	if rec.Timestamp() != nil && rec.Timestamp().GetData() != got.GetTimestamp().GetData() {
		return false
	}

	if rec.InsertedAt() != nil && rec.InsertedAt().GetData() != got.GetInsertedAt().GetData() {
		return false
	}

	if got.GetUpdatedAt().GetData() != got.GetInsertedAt().GetData() ||
		(got.GetUpdatedAt() == nil) != (got.GetInsertedAt() == nil) {
		return false
	}

	return postingsEqual(rec.Postings(), got.GetPostings()) &&
		pcvSnapshotMatches(rec.PostCommitVolumes(), got.GetPostCommitVolumes())
}

// logWindow is the page the model predicts when every row is decided: the
// required rows, truncated to pageSize. Optional rows are left out, so it is a
// diagnostic rendering only — legality is logWindowMatches, which admits them.
func logWindow(ls oracle.LedgerState, ledger string, filter *commonpb.QueryFilter, afterSeq uint64, reverse bool, pageSize int) []uint64 {
	var window []uint64

	for _, row := range logWindowRows(ls, ledger, filter, afterSeq, reverse) {
		if !row.required {
			continue
		}

		window = append(window, row.id)
		if len(window) == pageSize {
			break
		}
	}

	return window
}

// runLogQuery drives one ListLogs page and checks it against the model.
func runLogQuery(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	ledger, _ := pickLedgerReadTarget(src, c.liveLedgerNamesSnapshot(), 0)

	var filter *commonpb.QueryFilter
	if !oneIn(src, 4) {
		filter = genLogFilter(src, ledger, c.modelLogDateSample(ledger), 0)
	}
	filter = rollFilterShape(src, filter)

	refused := classifyRejectedFilter(filter, commonpb.QueryTarget_QUERY_TARGET_LOGS)

	requestedPageSize, pageSize := queryPageSize(src)
	noteClampedPageSize(requestedPageSize, pageSize)

	var (
		cursor   string
		afterSeq uint64
		back     bool
	)

	reverse := oneIn(src, 2)

	malformed, rolled := rollMalformedCursor(src)
	switch {
	case rolled:
		cursor = malformed
	case oneIn(src, 2):
		// A ledger-local log id, aimed at the log the ledger actually holds so
		// the resume lands inside the range rather than always in its first
		// page: a few below the model's head, and occasionally far past it so
		// the empty tail is exercised too. One in four pages back from it.
		afterSeq = c.rollLogResumeID(src, ledger)
		back = oneIn(src, 4)
		cursor = pagecursor.Cursor{Key: strconv.FormatUint(afterSeq, 10), Back: back}.Encode()
	case oneIn(src, 16):
		// A keyless back cursor serves the last page.
		back = true
		cursor = pagecursor.Cursor{Back: true}.Encode()
	}

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()

	defer c.finishRead(readID)

	// A linearizable read is served at a fixed Raft horizon at or past every
	// bulk whose response this driver has observed, with the read projection
	// certified up to it (EN-1946), so the window stays representable by a
	// candidate base.
	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")
	responseFrontier := c.beginResponseFrontier()
	stream, err := client.ListLogs(readCtx, &servicepb.ListLogsRequest{
		Ledger: ledger,
		Options: &commonpb.ListOptions{
			PageSize: modelWireSize(requestedPageSize),
			Cursor:   cursor,
			Reverse:  reverse,
			Filter:   filter,
		},
	})

	var (
		logs              []*commonpb.Log
		next              string
		nextRaw, previous string
	)

	if err == nil {
		logs, err = drainStream(stream)
	}

	if err == nil {
		next = nextCursorOf(stream)
		nextRaw, previous = nextTokenOf(stream), previousTokenOf(stream)
	}

	maxTicket := responseFrontier()
	if status.Code(err) == codes.NotFound {
		c.validateLedgerNotFound(maxTicket, ledger, "ListLogs")

		return
	}

	if err != nil && !internal.IsTransient(err) && !isShutdownError(err) && rolled && status.Code(err) == codes.InvalidArgument {
		// A refused cursor may be reported ahead of a refused filter.
		refused = rejectedFilter{}
	}
	if err != nil && (!internal.IsTransient(err) || isIndexNotReady(err)) && !isShutdownError(err) &&
		c.handleRejectedFilterError(maxTicket, refused, commonpb.QueryTarget_QUERY_TARGET_LOGS, ledger, filter, err) {
		return
	}

	errKind, gated := classifyLogQueryError(err)
	if !gated {
		if internal.IsTransient(err) || isShutdownError(err) {
			return
		}

		if handleMalformedCursorError(rolled, "log", cursor, err) {
			return
		}

		assert.Unreachable("singleton_driver_model: ListLogs returned unexpected error", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"error":  err.Error(),
		})

		return
	}

	if rolled && err != nil {
		// The handler decodes the cursor before the filter compiles, so an
		// index gate cannot answer ahead of the cursor's refusal.
		handleMalformedCursorError(rolled, "log", cursor, err)

		return
	}

	if rolled {
		assert.Unreachable("singleton_driver_model: malformed log cursor returned results", internal.Details{
			"cursor": cursor,
			"rows":   len(logs),
		})

		return
	}

	if err == nil && assertRefusedFilterServedNothing(refused, commonpb.QueryTarget_QUERY_TARGET_LOGS, ledger, filter, len(logs)) {
		return
	}

	if err == nil {
		requestKey := ""
		if afterSeq > 0 {
			requestKey = strconv.FormatUint(afterSeq, 10)
		}
		page := serverLogRows(logs)
		first, last := "", lastLogKey(page)
		if len(page) > 0 {
			first = strconv.FormatUint(page[0].id, 10)
		}
		if !cursorLinksLegal(requestKey, back, first, last, len(page), nextRaw, previous) {
			assert.Unreachable("singleton_driver_model: log page links break the cursor contract", internal.Details{
				"ledger": ledger, "cursor": requestKey, "back": back, "rows": len(page),
				"next": nextRaw, "previous": previous,
			})

			return
		}
	}

	if back {
		// A back page is the window after the cursor read the other way,
		// served in query order; its previous link plays the next link's part.
		slices.Reverse(logs)
		c.validateLogQuery(ctx, client, maxTicket, ledger, filter, afterSeq, !reverse, pageSize, logs, previousCursorKey(previous), neededLogIndexes(filter), errKind, err)
		if err == nil {
			emitCoverage(true, coverageBackPageMessage, internal.Details{"ledger": ledger})
		}

		return
	}

	c.validateLogQuery(ctx, client, maxTicket, ledger, filter, afterSeq, reverse, pageSize, logs, next, neededLogIndexes(filter), errKind, err)
}

// classifyLogQueryError maps a ListLogs outcome to its class. ok=false means
// the error is not one the index gate produces, so the caller decides whether
// it is environmental. The not-ready rejection rides codes.Unavailable, which
// sits inside internal.IsTransient, so classifying must happen before any
// transient bail: an index gate refusing a filter the model can serve — or
// refusing one that needs no index — is a finding, not a blip.
func classifyLogQueryError(err error) (indexedErrKind, bool) {
	switch {
	case err == nil:
		return indexedErrNone, true
	case isIndexNotFound(err), isIndexNotReady(err):
		return indexedErrNotReady, true
	default:
		return indexedErrNone, false
	}
}

// serverLogIDs pulls the ledger-local ids out of a page.
func serverLogIDs(logs []*commonpb.Log) []uint64 {
	out := make([]uint64, 0, len(logs))
	for _, l := range logs {
		out = append(out, l.GetPayload().GetApply().GetLog().GetId())
	}

	return out
}

// validateLogQuery checks one ListLogs outcome against the model. needed holds
// the canonical IDs of the indexes the filter reads (see neededLogIndexes) and
// errKind the observed outcome class, so the legal outcomes per candidate base
// are the ones every index-backed target shares (indexedQueryOutcomeLegal):
//
//   - a page is legal iff the base holds every needed index and the page is
//     that base's ordered window;
//   - a not-ready refusal is legal iff some needed index is not active on the
//     base — so a refusal of a filter needing no index is a finding, and so is
//     a page served for an index no base holds.
func (c *Checker) validateLogQuery(ctx context.Context, client servicepb.BucketServiceClient, maxTicket uint64, ledger string, filter *commonpb.QueryFilter, afterSeq uint64, reverse bool, pageSize int, serverLogs []*commonpb.Log, next string, needed map[string]struct{}, errKind indexedErrKind, err error) {
	page := serverLogRows(serverLogs)
	ids := serverLogIDs(serverLogs)

	// A page must always be ordered in its direction, within the cursor, and no
	// longer than requested — properties that hold whatever the filter reads.
	for i, id := range ids {
		outsideCursor := afterSeq > 0 && (!reverse && id <= afterSeq || reverse && id >= afterSeq)
		outOfOrder := i > 0 && (!reverse && id <= ids[i-1] || reverse && id >= ids[i-1])
		if outsideCursor || outOfOrder || len(ids) > pageSize {
			assert.Unreachable("singleton_driver_model: log page violates its own ordering", internal.Details{
				"ledger":    ledger,
				"filter":    describeFilter(filter),
				"afterSeq":  afterSeq,
				"reverse":   reverse,
				"pageSize":  pageSize,
				"serverIds": joinUint64(ids),
			})

			return
		}
	}

	// Nothing in this workload configures a signing key, so a signed log on a
	// read means the server signed something this driver cannot account for.
	for _, row := range page {
		if row.signed {
			assert.Unreachable("singleton_driver_model: log page carries a response signature", internal.Details{
				"ledger": ledger,
				"logId":  row.id,
			})

			return
		}
	}

	matched := c.matchesModel(maxTicket, "LOGQUERY", func(base oracle.GlobalState) bool {
		ls, live := liveLedgerState(base, ledger)
		if !live {
			return false
		}

		return logOutcomeLegal(ls, ledger, filter, needed, errKind, page, afterSeq, reverse, pageSize, next)
	})

	c.noteQueryCoverage(ledger, commonpb.QueryTarget_QUERY_TARGET_LOGS, filter, needed,
		matched && errKind == indexedErrNone, len(page))

	if matched {
		if errKind == indexedErrNotReady {
			assert.Reachable("singleton_driver_model: log query gated on a missing index", internal.Details{"ledger": ledger})
		} else {
			assert.Reachable("singleton_driver_model: log query served results", internal.Details{"ledger": ledger})
			if reverse && len(page) > 0 {
				// Coverage: a descending page matched the model.
				assert.Reachable("singleton_driver_model: reverse log query served results", internal.Details{"ledger": ledger})
			}
			emitCoverage(slices.ContainsFunc(page, func(row serverLogRow) bool { return row.accounts != "" }),
				coveragePurgedAccountsMessage, internal.Details{"ledger": ledger})
		}

		return
	}

	recheckIDs, recheckErr := recheckLogIDs(ctx, client, ledger)
	serverKinds, kindsErr := recheckLogKinds(ctx, client, ledger)

	details := internal.Details{
		"ledger":      ledger,
		"filter":      describeFilter(filter),
		"nextCursor":  next,
		"afterSeq":    afterSeq,
		"pageSize":    pageSize,
		"rows":        len(ids),
		"serverIds":   joinUint64(ids),
		"serverRows":  describeServerLogRows(page),
		"modelIds":    joinUint64(c.modelLogWindow(ledger, filter, afterSeq, reverse, pageSize)),
		"modelIdx":    c.describeLogIndexStates(ledger, needed),
		"modelDates":  c.describeLogDates(ledger),
		"recheck":     diagnosticDetail(joinUint64(recheckIDs), recheckErr),
		"modelKinds":  strings.Join(c.modelLogKinds(ledger), ","),
		"serverKinds": diagnosticDetail(strings.Join(serverKinds, ","), kindsErr),
	}
	if err != nil {
		details["error"] = err.Error()
	}

	assert.Unreachable("singleton_driver_model: log query outside model", details)
}

// describeServerLogRows renders every pinned field of a served page, the shape
// a field mismatch is read from: id:kind@date/seq[payload]{volume annotations}.
func describeServerLogRows(page []serverLogRow) string {
	parts := make([]string, 0, len(page))

	for _, row := range page {
		date := "?"
		if row.hasDate {
			date = strconv.FormatUint(row.date, 10)
		}

		parts = append(parts, strconv.FormatUint(row.id, 10)+":"+row.kind+"@"+date+
			"/seq"+strconv.FormatUint(row.sequence, 10)+"["+row.payload+"]"+
			"{purged="+row.purged+";newKept="+row.newKept+";ephemeral="+row.ephemeral+";accounts="+row.accounts+"}")
	}

	return strings.Join(parts, ",")
}

// logOutcomeLegal is the per-candidate verdict for one ListLogs outcome: the
// shared index-lifecycle legality, with the base's ordered log window as the
// result check.
func logOutcomeLegal(ls oracle.LedgerState, ledger string, filter *commonpb.QueryFilter, needed map[string]struct{}, errKind indexedErrKind, page []serverLogRow, afterSeq uint64, reverse bool, pageSize int, next string) bool {
	return indexedQueryOutcomeLegal(ls, commonpb.QueryTarget_QUERY_TARGET_LOGS, filter, needed, errKind, "", func(view oracle.LedgerState) bool {
		return logWindowMatches(view, ledger, filter, afterSeq, reverse, pageSize, page, next)
	})
}

// describeLogDates renders the committed model's (log id, learned date) pairs,
// an unlearned date as "?" — what a date-filter finding is decided by, so it
// must be readable from the finding's details alone. Capped: a long ledger's
// tail says nothing the head does not. Acquires c.mu.
func (c *Checker) describeLogDates(ledger string) string {
	const maxRendered = 24

	c.mu.Lock()
	defer c.mu.Unlock()

	rows := c.modelState.Ledger(ledger).LogDates()

	parts := make([]string, 0, min(len(rows), maxRendered))
	for _, row := range rows {
		if len(parts) == maxRendered {
			parts = append(parts, "…")

			break
		}

		date := "?"
		if row.Date != nil {
			date = strconv.FormatUint(row.Date.GetData(), 10)
		}

		parts = append(parts, strconv.FormatUint(row.ID, 10)+"="+date)
	}

	return strings.Join(parts, ",")
}

// modelLogDateSample returns the dates the committed model has learned for this
// ledger's logs, the scale genLogDateCond draws its bounds from. Acquires c.mu.
func (c *Checker) modelLogDateSample(ledger string) []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	return logDateSample(c.modelState.Ledger(ledger))
}

// logDateSample lists the dates ls's logs carry, the pool log-date bounds are
// drawn from.
func logDateSample(ls oracle.LedgerState) []uint64 {
	rows := ls.LogDates()

	out := make([]uint64, 0, len(rows))

	for _, row := range rows {
		if row.Date != nil {
			out = append(out, row.Date.GetData())
		}
	}

	return out
}

// describeLogIndexStates renders the committed model's lifecycle state for each
// needed index, for a finding's diagnostics. Acquires c.mu.
func (c *Checker) describeLogIndexStates(ledger string, needed map[string]struct{}) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	ls := c.modelState.Ledger(ledger)

	states := make([]string, 0, len(needed))
	for canon := range needed {
		states = append(states, canon+"="+indexStateLabelFull(ls, canon))
	}
	slices.Sort(states)

	return strings.Join(states, " ")
}

// modelLogWindow returns the log window on the committed modelState for a
// finding's diagnostics. Acquires c.mu.
func (c *Checker) modelLogWindow(ledger string, filter *commonpb.QueryFilter, afterSeq uint64, reverse bool, pageSize int) []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	return logWindow(c.modelState.Ledger(ledger), ledger, filter, afterSeq, reverse, pageSize)
}

// recheckLogIDs re-reads the ledger's logs unfiltered after the finding, at a
// later horizon. It separates "not yet visible at the first read's horizon"
// from "never visible": if the ids the model expected show up here, the page
// was a visibility question; if they never appear, the logs are absent.
func recheckLogIDs(ctx context.Context, client servicepb.BucketServiceClient, ledger string) ([]uint64, error) {
	stream, err := client.ListLogs(ctx, &servicepb.ListLogsRequest{
		Ledger:  ledger,
		Options: &commonpb.ListOptions{PageSize: 200},
	})
	if err != nil {
		return nil, err
	}

	logs, err := drainStream(stream)
	if err != nil {
		return nil, err
	}

	return serverLogIDs(logs), nil
}

func (c *Checker) modelLogKinds(ledger string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.modelState.Ledger(ledger).LogKinds()
}

// recheckLogKinds names the payload arm of each log the server actually holds,
// so a surplus in the model can be attributed to a request kind.
func recheckLogKinds(ctx context.Context, client servicepb.BucketServiceClient, ledger string) ([]string, error) {
	stream, err := client.ListLogs(ctx, &servicepb.ListLogsRequest{
		Ledger:  ledger,
		Options: &commonpb.ListOptions{PageSize: 200},
	})
	if err != nil {
		return nil, err
	}

	logs, err := drainStream(stream)
	if err != nil {
		return nil, err
	}

	out := make([]string, 0, len(logs))
	for _, l := range logs {
		out = append(out, serverLogKind(l))
	}

	return out, nil
}

// diagnosticDetail renders a best-effort recheck into a finding detail. A
// failed diagnostic RPC must be distinguishable from a genuinely empty server
// view — an empty recheck otherwise corrupts the triage of a real finding.
func diagnosticDetail(value string, err error) string {
	if err != nil {
		return "recheck failed: " + err.Error()
	}

	return value
}

// rollLogResumeID picks a ledger-local log id to resume a ListLogs page at.
// Mostly just inside the ledger's committed head so the skip lands in the middle
// of the range; one roll in eight lands past everything it holds, which must
// serve an empty page rather than wrap. Acquires c.mu.
func (c *Checker) rollLogResumeID(src *generation.Source, ledger string) uint64 {
	c.mu.Lock()
	rows := c.modelState.Ledger(ledger).LogRows()
	c.mu.Unlock()

	var head uint64
	for _, row := range rows {
		head = max(head, row.ID)
	}

	if head == 0 || oneIn(src, 8) {
		return head + 1 + src.Uint64Range(0, 16-1)
	}

	return 1 + src.Uint64Range(0, head-1)
}
