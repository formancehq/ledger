package query

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/pkg/bitset"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// leaves builds the leaf iterators whose PHYSICAL traversal depends on the
// direction of the page being served — a Pebble cursor driven
// First/Next versus Last/Prev, a bitset word walked from its lowest set bit
// versus its highest, an event group resolved forwards versus backwards.
//
// These factories are the only direction-specific construction in the
// compiler: the generic compile[D] recursion obtains its leaves through
// leavesFor[D] and composes them with the generic readstore combinators.
//
// Deliberately absent: the materializing range leaves. Draining a scan into a
// sorted slice is direction-free, so both directions run the same ascending
// range scan and hand the one sorted result to Slice[D]. A descending page
// over a materialized range therefore costs no second collection.
type leaves[D readstore.Direction] interface {
	// accountUniverse is every account in the ledger.
	accountUniverse(ctx *compileCtx) (readstore.Iterator[D], error)
	// txUniverse is every transaction in the ledger.
	txUniverse(ctx *compileCtx) (readstore.Iterator[D], error)
	// logUniverse is every log in the ledger.
	logUniverse(ctx *compileCtx) (readstore.Iterator[D], error)

	// accountPrefix is every account under a chart-of-accounts prefix.
	accountPrefix(ctx *compileCtx, addrPrefix string) (readstore.Iterator[D], error)

	// eventResolve resolves the latest metadata event at or below the
	// reader's pin for every entity under prefix.
	eventResolve(ctx *compileCtx, prefix []byte) (readstore.Iterator[D], error)

	// prefixScan is an entity-ordered scan of one index prefix.
	prefixScan(ctx *compileCtx, prefix []byte, entityOffset, entityLen int) (readstore.Iterator[D], error)
	// stampGatedPrefix is prefixScan with the fold-sequence gate armed at the
	// reader's pin. The gate MUST be present in both directions: a row
	// written past the pin that one direction hides and the other admits is a
	// direction-dependent visibility bug, and a whole-set parity test cannot
	// see it, because both directions are compared against the same pinned
	// view.
	stampGatedPrefix(ctx *compileCtx, prefix []byte, entityOffset, entityLen int) (readstore.Iterator[D], error)

	// txRange is the transaction universe restricted to [lower, upper) on the
	// transaction id. A nil bound is open on that side.
	txRange(ctx *compileCtx, lower, upper []byte) (readstore.Iterator[D], error)

	// logRange is the ledger-log universe restricted to [lower, upper) on the
	// log id. A nil bound is open on that side.
	logRange(ctx *compileCtx, lower, upper []byte) (readstore.Iterator[D], error)

	// bitset walks the set bits of bs as 8-byte big-endian transaction ids.
	bitset(bs *bitset.Bitset) readstore.Iterator[D]
}

// ascLeaves builds the ascending leaves.
type ascLeaves struct{}

func (ascLeaves) accountUniverse(ctx *compileCtx) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewPebbleAccountIterator(ctx.pebbleReader, ctx.ledgerName)
}

func (ascLeaves) txUniverse(ctx *compileCtx) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewPebbleTxIterator(ctx.pebbleReader, ctx.ledgerName)
}

func (ascLeaves) logUniverse(ctx *compileCtx) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewLedgerLogIterator(ctx.indexReader, ctx.kb, ctx.ledgerName)
}

func (ascLeaves) accountPrefix(ctx *compileCtx, addrPrefix string) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewPebbleAccountPrefixIterator(ctx.pebbleReader, ctx.ledgerName, addrPrefix)
}

func (ascLeaves) eventResolve(ctx *compileCtx, prefix []byte) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewEventResolveIterator(ctx.indexReader, prefix, ctx.pin)
}

func (ascLeaves) prefixScan(ctx *compileCtx, prefix []byte, entityOffset, entityLen int) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewPrefixIterator(ctx.indexReader, prefix, entityOffset, entityLen)
}

func (ascLeaves) stampGatedPrefix(ctx *compileCtx, prefix []byte, entityOffset, entityLen int) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewStampGatedPrefixIterator(ctx.indexReader, prefix, entityOffset, entityLen, ctx.pin)
}

func (ascLeaves) txRange(ctx *compileCtx, lower, upper []byte) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewPebbleTxRangeIterator(ctx.pebbleReader, ctx.ledgerName, lower, upper)
}

func (ascLeaves) logRange(ctx *compileCtx, lower, upper []byte) (readstore.Iterator[readstore.Asc], error) {
	return readstore.NewLedgerLogRangeIterator(ctx.indexReader, ctx.kb, ctx.ledgerName, lower, upper)
}

func (ascLeaves) bitset(bs *bitset.Bitset) readstore.Iterator[readstore.Asc] {
	return readstore.NewBitsetIterator(bs)
}

// descLeaves builds the descending leaves. Every method is the physical
// mirror of its ascending twin; nothing about what the filter MEANS lives
// here.
type descLeaves struct{}

func (descLeaves) accountUniverse(ctx *compileCtx) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewPebbleReverseAccountIterator(ctx.pebbleReader, ctx.ledgerName)
}

func (descLeaves) txUniverse(ctx *compileCtx) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewPebbleReverseTxIterator(ctx.pebbleReader, ctx.ledgerName)
}

func (descLeaves) logUniverse(ctx *compileCtx) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewReverseLedgerLogIterator(ctx.indexReader, ctx.kb, ctx.ledgerName)
}

func (descLeaves) accountPrefix(ctx *compileCtx, addrPrefix string) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewPebbleReverseAccountPrefixIterator(ctx.pebbleReader, ctx.ledgerName, addrPrefix)
}

func (descLeaves) eventResolve(ctx *compileCtx, prefix []byte) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewReverseEventResolveIterator(ctx.indexReader, prefix, ctx.pin)
}

func (descLeaves) prefixScan(ctx *compileCtx, prefix []byte, entityOffset, entityLen int) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewReversePrefixIterator(ctx.indexReader, prefix, entityOffset, entityLen)
}

func (descLeaves) stampGatedPrefix(ctx *compileCtx, prefix []byte, entityOffset, entityLen int) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewStampGatedReversePrefixIterator(ctx.indexReader, prefix, entityOffset, entityLen, ctx.pin)
}

func (descLeaves) txRange(ctx *compileCtx, lower, upper []byte) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewPebbleReverseTxRangeIterator(ctx.pebbleReader, ctx.ledgerName, lower, upper)
}

func (descLeaves) logRange(ctx *compileCtx, lower, upper []byte) (readstore.Iterator[readstore.Desc], error) {
	return readstore.NewReverseLedgerLogRangeIterator(ctx.indexReader, ctx.kb, ctx.ledgerName, lower, upper)
}

func (descLeaves) bitset(bs *bitset.Bitset) readstore.Iterator[readstore.Desc] {
	return readstore.NewReverseBitsetIterator(bs)
}

var (
	_ leaves[readstore.Asc]  = ascLeaves{}
	_ leaves[readstore.Desc] = descLeaves{}
)

// leavesFor returns the leaf factories for direction D.
func leavesFor[D readstore.Direction]() leaves[D] {
	var d D
	switch any(d).(type) {
	case readstore.Asc:
		return any(ascLeaves{}).(leaves[D])
	case readstore.Desc:
		return any(descLeaves{}).(leaves[D])
	default:
		panic(fmt.Sprintf("invariant: unknown direction %T", d))
	}
}

func isDesc[D readstore.Direction]() bool {
	var d D
	_, desc := any(d).(readstore.Desc)

	return desc
}

// profileLabels holds the profile label and kind strings that differ by
// direction. Labels with operands are Sprintf formats; keeping them whole
// keeps label building as cheap as a constant format.
type profileLabels struct {
	accountUniverse string
	accountKind     string
	txUniverse      string
	txKind          string
	logUniverse     string
	logKind         string
	and             string
	or              string
	not             string
	reversions      string
	metaString      string
	metaInt         string
	metaIntRange    string
	metaUint        string
	metaUintRange   string
	metaBool        string
	metaNonNull     string
	metaNull        string
	metaExists      string
	accountPrefix   string
	addressTx       string
	exactAddress    string
	reference       string
	hasAsset        string
	txID            string
	txIDRange       string
	dateRange       string
	logDateRange    string
	logID           string
	logIDRange      string
}

var ascLabels = profileLabels{
	accountUniverse: "PebbleAccountIterator(%s)",
	accountKind:     "PebbleAccount",
	txUniverse:      "PebbleTxIterator(%s)",
	txKind:          "PebbleTx",
	logUniverse:     "LedgerLogIterator(%s)",
	logKind:         "LedgerLog",
	and:             "AndIterator",
	or:              "OrIterator",
	not:             "NotIterator",
	reversions:      "BitsetIterator(reversions:%s)",
	metaString:      "EventResolveIterator(midx:%s:%s:%s=string)",
	metaInt:         "EventResolveIterator(midx:%s:%s:%s=int)",
	metaIntRange:    "SliceIterator(midx:%s:%s:%s=int range)",
	metaUint:        "EventResolveIterator(midx:%s:%s:%s=uint)",
	metaUintRange:   "SliceIterator(midx:%s:%s:%s=uint range)",
	metaBool:        "EventResolveIterator(midx:%s:%s:%s=bool)",
	metaNonNull:     "EventResolveIterator(eidx:%s:%s:%s non-null)",
	metaNull:        "EventResolveIterator(eidx:%s:%s:%s null)",
	metaExists:      "OrIterator(eidx:%s:%s:%s exists)",
	accountPrefix:   "PebbleAccountIterator(%s:%s*)",
	addressTx:       "AddressTxIterator(%s)",
	exactAddress:    "SliceIterator(exact:%s)",
	reference:       "PrefixIterator(txref:%s:%s)",
	hasAsset:        "PrefixIterator(abya:%s:%s/%d)",
	txID:            "SliceIterator(pebble:%s:tx:id=%d)",
	txIDRange:       "PebbleTxRangeIterator(%s:id range)",
	dateRange:       "SliceIterator(%s:%s range)",
	logDateRange:    "MonotoneDateIterator(lldt:%s range)",
	logID:           "SliceIterator(llog:%s:id=%d)",
	logIDRange:      "LedgerLogRangeIterator(%s:id range)",
}

var descLabels = profileLabels{
	accountUniverse: "PebbleReverseAccountIterator(%s)",
	accountKind:     "PebbleReverseAccount",
	txUniverse:      "PebbleReverseTxIterator(%s)",
	txKind:          "PebbleReverseTx",
	logUniverse:     "ReverseLedgerLogIterator(%s)",
	logKind:         "ReverseLedgerLog",
	and:             "ReverseAndIterator",
	or:              "ReverseOrIterator",
	not:             "ReverseNotIterator",
	reversions:      "ReverseBitsetIterator(reversions:%s)",
	metaString:      "ReverseEventResolveIterator(midx:%s:%s:%s=string)",
	metaInt:         "ReverseEventResolveIterator(midx:%s:%s:%s=int)",
	metaIntRange:    "ReverseSliceIterator(midx:%s:%s:%s=int range)",
	metaUint:        "ReverseEventResolveIterator(midx:%s:%s:%s=uint)",
	metaUintRange:   "ReverseSliceIterator(midx:%s:%s:%s=uint range)",
	metaBool:        "ReverseEventResolveIterator(midx:%s:%s:%s=bool)",
	metaNonNull:     "ReverseEventResolveIterator(eidx:%s:%s:%s non-null)",
	metaNull:        "ReverseEventResolveIterator(eidx:%s:%s:%s null)",
	metaExists:      "ReverseOrIterator(eidx:%s:%s:%s exists)",
	accountPrefix:   "PebbleReverseAccountIterator(%s:%s*)",
	addressTx:       "ReverseAddressTxIterator(%s)",
	exactAddress:    "ReverseSliceIterator(exact:%s)",
	reference:       "ReversePrefixIterator(txref:%s:%s)",
	hasAsset:        "ReversePrefixIterator(abya:%s:%s/%d)",
	txID:            "ReverseSliceIterator(pebble:%s:tx:id=%d)",
	txIDRange:       "PebbleReverseTxRangeIterator(%s:id range)",
	dateRange:       "ReverseSliceIterator(%s:%s range)",
	logDateRange:    "ReverseMonotoneDateIterator(lldt:%s range)",
	logID:           "ReverseSliceIterator(llog:%s:id=%d)",
	logIDRange:      "ReverseLedgerLogRangeIterator(%s:id range)",
}

// labelsFor returns the profile labels for direction D.
func labelsFor[D readstore.Direction]() *profileLabels {
	if isDesc[D]() {
		return &descLabels
	}

	return &ascLabels
}

// creatingErr wraps a failure to build a directional leaf.
func creatingErr[D readstore.Direction](what string, err error) error {
	if isDesc[D]() {
		what = "reverse " + what
	}

	return fmt.Errorf("creating %s: %w", what, err)
}
