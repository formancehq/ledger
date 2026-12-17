package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ReadLastAuditSequence returns the last audit entry sequence from the given reader. Returns 0 if no entries exist.
func ReadLastAuditSequence(reader dal.PebbleReader) (uint64, error) {
	entry, err := ReadLastAuditEntry(reader)
	if err != nil {
		return 0, err
	}

	if entry == nil {
		return 0, nil
	}

	return entry.GetSequence(), nil
}

// ReadAuditHeadSequence returns the highest audit key's sequence without
// decoding its record. Returns zero if there are no audit entries.
func ReadAuditHeadSequence(reader dal.PebbleReader) (uint64, error) {
	return readLastHistorySequence(reader, dal.SubHistoryAudit)
}

// ReadLastAuditEntry returns the last audit entry from the given reader, or nil if none exist.
func ReadLastAuditEntry(reader dal.PebbleReader) (*auditpb.AuditEntry, error) {
	record, err := dal.ReadLastEntry[*auditpb.AuditRecord](reader, dal.ZoneHistory, dal.SubHistoryAudit)
	if err != nil {
		return nil, fmt.Errorf("reading last audit entry: %w", err)
	}

	if record != nil && record.GetEntry() == nil {
		return nil, errors.New("last audit record has no header")
	}

	return record.GetEntry(), nil
}

// ReadAuditEntries returns a cursor over audit entries after the given sequence from the given reader.
// Use afterSequence=nil to return all entries, or a pointer to a sequence to filter.
func ReadAuditEntries(ctx context.Context, reader dal.PebbleReader, afterSequence *uint64) (cursor.Cursor[*auditpb.AuditEntry], error) {
	records, err := ReadAuditRecords(ctx, reader, afterSequence)
	if err != nil {
		return nil, err
	}

	return &auditHeaderCursor{Cursor: records}, nil
}

type auditHeaderCursor struct {
	cursor.Cursor[*auditpb.AuditRecord]
}

func (c *auditHeaderCursor) Next() (*auditpb.AuditEntry, error) {
	record, err := c.Cursor.Next()
	if err != nil {
		return nil, err
	}
	if record.GetEntry() == nil {
		return nil, errors.New("audit record has no header")
	}

	return record.GetEntry(), nil
}

// ReadAuditRecords streams the primary audit values including private committed effects.
func ReadAuditRecords(ctx context.Context, reader dal.PebbleReader, afterSequence *uint64) (cursor.Cursor[*auditpb.AuditRecord], error) {
	_, span := queryTracer.Start(ctx, "query.list_audit_entries")
	defer span.End()

	kb := dal.NewKeyBuilder()
	kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit)

	if afterSequence != nil && *afterSequence != math.MaxUint64 {
		kb.PutUint64(*afterSequence + 1)
	}

	lowerBound := kb.Build()

	upperBound := dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryAudit)
	if afterSequence != nil && *afterSequence == math.MaxUint64 {
		lowerBound = upperBound
	}

	iter, err := dal.NewBoundedIter(reader, lowerBound, upperBound)
	if err != nil {
		return nil, fmt.Errorf("creating iterator for audit entries: %w", err)
	}

	return dal.NewProtoCursor[*auditpb.AuditRecord](iter), nil
}

// ReadAuditEntriesPage returns a bounded page of audit entries honoring an
// index-compiled filter, an opaque sequence cursor, reverse iteration and a
// page size — the audit analogue of the index-backed transaction/account list
// paths. It reads entries from reader (the audit zone in the main store) and,
// when the filter narrows to an explicit sequence set, resolves that set via
// the readstore audit index (already applied by the caller through
// CompileAuditFilter).
//
// Parameters:
//   - candidateSeqs / narrowed: the compiled filter's index result. When
//     narrowed is true, candidateSeqs is the ascending set of matching audit
//     sequences and only those are materialized. When false, every entry in
//     [loSeq, hiSeq] is a candidate.
//   - loSeq, hiSeq: inclusive audit-sequence bounds (from the bare seq field and
//     from the compiled filter). Defaults span the whole zone.
//   - afterSeq: opaque cursor; 0 means "from the head". Exclusive.
//   - reverse: false streams ascending by sequence (oldest first); true streams
//     descending (newest first).
//   - pageSize: maximum entries to return.
func ReadAuditEntriesPage(
	ctx context.Context,
	reader dal.PebbleReader,
	candidateSeqs []uint64,
	narrowed bool,
	loSeq, hiSeq uint64,
	afterSeq uint64,
	reverse bool,
	pageSize uint32,
) (cursor.Cursor[*auditpb.AuditEntry], error) {
	_, span := queryTracer.Start(ctx, "query.list_audit_entries_page",
		trace.WithAttributes(
			attribute.Bool("narrowed", narrowed),
			attribute.Bool("reverse", reverse),
			attribute.Int64("page_size", int64(pageSize)),
		))
	defer span.End()

	if narrowed {
		return readAuditPageFromSeqSet(reader, candidateSeqs, loSeq, hiSeq, afterSeq, reverse, pageSize)
	}

	return readAuditPageFromZone(reader, loSeq, hiSeq, afterSeq, reverse, pageSize)
}

// readAuditPageFromSeqSet materializes a page from an explicit, ascending set
// of candidate sequences. The window ([loSeq, hiSeq]), reverse ordering and the
// exclusive cursor are applied on the sequence slice first; then entries are
// materialized in order and the page is capped at pageSize entries.
func readAuditPageFromSeqSet(
	reader dal.PebbleReader,
	seqs []uint64,
	loSeq, hiSeq, afterSeq uint64,
	reverse bool,
	pageSize uint32,
) (cursor.Cursor[*auditpb.AuditEntry], error) {
	// Restrict to the [loSeq, hiSeq] window carried by the compiled filter.
	filtered := seqs[:0:0]
	for _, s := range seqs {
		if s >= loSeq && s <= hiSeq {
			filtered = append(filtered, s)
		}
	}

	if reverse {
		slices.Reverse(filtered)
	}

	// Apply the exclusive cursor.
	if afterSeq != 0 {
		idx := 0
		for idx < len(filtered) {
			s := filtered[idx]
			if (!reverse && s <= afterSeq) || (reverse && s >= afterSeq) {
				idx++

				continue
			}

			break
		}
		filtered = filtered[idx:]
	}

	entries := make([]*auditpb.AuditEntry, 0, min(len(filtered), pageCap(pageSize)))
	for _, s := range filtered {
		// Audit history is permanent: an indexed sequence missing from the
		// zone is a consistency failure, never a legitimate miss.
		entry, err := ReadAuditEntry(context.Background(), reader, s)
		if err != nil {
			return nil, fmt.Errorf("reading audit entry %d: %w", s, err)
		}

		entries = append(entries, entry)

		if pageSize > 0 && uint64(len(entries)) >= uint64(pageSize) {
			break
		}
	}

	return cursor.NewSliceCursor(entries), nil
}

// pageCap returns a sane initial capacity for a page slice: pageSize when set,
// else a small default to avoid a zero-cap allocation growth loop.
func pageCap(pageSize uint32) int {
	if pageSize == 0 {
		return 16
	}

	return int(pageSize)
}

// readAuditPageFromZone streams a page directly from the audit zone within the
// [loSeq, hiSeq] window, honoring the exclusive cursor and reverse iteration.
func readAuditPageFromZone(
	reader dal.PebbleReader,
	loSeq, hiSeq, afterSeq uint64,
	reverse bool,
	pageSize uint32,
) (cursor.Cursor[*auditpb.AuditEntry], error) {
	// Lower bound (inclusive): max(loSeq, afterSeq+1 in ascending).
	lo := loSeq
	hi := hiSeq

	if !reverse && afterSeq != 0 && afterSeq+1 > lo {
		lo = afterSeq + 1
	}
	if reverse && afterSeq != 0 && afterSeq-1 < hi {
		hi = afterSeq - 1
	}
	if lo > hi {
		return cursor.NewSliceCursor([]*auditpb.AuditEntry{}), nil
	}

	kb := dal.NewKeyBuilder()
	lowerBound := kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(lo).Build()

	kb2 := dal.NewKeyBuilder()

	var upperBound []byte

	if hi == ^uint64(0) {
		// hi+1 would wrap. The prefix successor is the bound that includes the
		// entry at MaxUint64; a 0xFF run appended to the prefix is byte-identical
		// to that entry's key and would exclude the very row hi asks for.
		upperBound = dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryAudit)
	} else {
		// Upper bound is exclusive, so hi+1 includes hi.
		upperBound = kb2.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(hi + 1).Build()
	}

	iter, err := dal.NewBoundedIter(reader, lowerBound, upperBound)
	if err != nil {
		return nil, fmt.Errorf("creating iterator for audit entries: %w", err)
	}

	entries := make([]*auditpb.AuditEntry, 0, pageCap(pageSize))
	valid := iter.Last
	if !reverse {
		valid = iter.First
	}

	for ok := valid(); ok; {
		value, valErr := iter.ValueAndErr()
		if valErr != nil {
			_ = iter.Close()

			return nil, fmt.Errorf("reading audit entry value: %w", valErr)
		}

		record := &auditpb.AuditRecord{}
		if unmarshalErr := record.UnmarshalVT(value); unmarshalErr != nil {
			_ = iter.Close()

			return nil, fmt.Errorf("unmarshaling audit entry: %w", unmarshalErr)
		}

		if record.GetEntry() == nil {
			_ = iter.Close()

			return nil, errors.New("audit record has no header")
		}
		entries = append(entries, record.GetEntry())
		if pageSize > 0 && uint64(len(entries)) >= uint64(pageSize) {
			break
		}

		if reverse {
			ok = iter.Prev()
		} else {
			ok = iter.Next()
		}
	}

	if closeErr := iter.Close(); closeErr != nil {
		return nil, fmt.Errorf("closing audit entry iterator: %w", closeErr)
	}

	return cursor.NewSliceCursor(entries), nil
}

// ReadAuditItems returns all audit items for the given audit sequence.
// Items are returned sorted by order_index (natural Pebble key order).
func ReadAuditItems(ctx context.Context, reader dal.PebbleReader, auditSequence uint64) ([]*auditpb.AuditItem, error) {
	_, span := queryTracer.Start(ctx, "query.read_audit_items",
		trace.WithAttributes(attribute.Int64("audit_sequence", int64(auditSequence)))) // #nosec G115 -- The signed conversion is for the trace attribute only; the sequence remains unsigned.
	defer span.End()

	kb := dal.NewKeyBuilder()
	kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(auditSequence)
	lowerBound := kb.Snapshot()
	kb.Reset()

	// auditSequence+1 wraps at MaxUint64, and a wrapped bound sorts BELOW the
	// lower one: Pebble reads the range as empty and the items of that entry
	// silently vanish, which on the audit path reads as an entry with no orders.
	// The prefix successor is the correct bound for the last addressable entry.
	var upperBound []byte

	if auditSequence == math.MaxUint64 {
		upperBound = dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryAuditItem)
	} else {
		kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(auditSequence + 1)
		upperBound = kb.Build()
	}

	iter, err := dal.NewBoundedIter(reader, lowerBound, upperBound)
	if err != nil {
		return nil, fmt.Errorf("creating iterator for audit items: %w", err)
	}

	defer func() { _ = iter.Close() }()

	var items []*auditpb.AuditItem

	for iter.First(); iter.Valid(); iter.Next() {
		value, valErr := iter.ValueAndErr()
		if valErr != nil {
			return nil, fmt.Errorf("reading audit item value: %w", valErr)
		}

		item := &auditpb.AuditItem{}
		if unmarshalErr := proto.Unmarshal(value, item); unmarshalErr != nil {
			return nil, fmt.Errorf("unmarshaling audit item: %w", unmarshalErr)
		}

		items = append(items, item)
	}

	return items, nil
}

// ReadAuditEntry returns a single audit entry by sequence number.
// Returns domain.ErrNotFound if the entry does not exist.
func ReadAuditEntry(ctx context.Context, reader dal.PebbleGetter, sequence uint64) (*auditpb.AuditEntry, error) {
	record, err := ReadAuditRecord(ctx, reader, sequence)
	if err != nil {
		return nil, err
	}

	return record.GetEntry(), nil
}

// ReadAuditRecord reads the private persisted audit value by sequence.
func ReadAuditRecord(ctx context.Context, reader dal.PebbleGetter, sequence uint64) (*auditpb.AuditRecord, error) {
	_, span := queryTracer.Start(ctx, "query.get_audit_entry",
		trace.WithAttributes(attribute.Int64("sequence", int64(sequence)))) // #nosec G115 -- The signed conversion is for the trace attribute only; the sequence remains unsigned.
	defer span.End()

	kb := dal.NewKeyBuilder()
	kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(sequence)

	record, err := dal.ReadProto[*auditpb.AuditRecord](reader, kb.Build())
	if err != nil {
		return nil, fmt.Errorf("reading audit entry %d: %w", sequence, err)
	}

	if record == nil {
		return nil, domain.ErrNotFound
	}
	if record.GetEntry() == nil {
		return nil, fmt.Errorf("audit record %d has no header", sequence)
	}

	return record, nil
}
