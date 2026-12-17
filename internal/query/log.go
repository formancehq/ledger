package query

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/cockroachdb/pebble/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// ReadLastLog returns the full last log entry from the given reader. Returns nil if no logs exist.
func ReadLastLog(reader dal.PebbleReader) (*commonpb.Log, error) {
	iter, err := ReadLogsSinceRaw(context.Background(), reader, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()
	if !iter.Last() {
		return nil, iter.Error()
	}
	log := &commonpb.Log{}
	if err := iter.DecodeLog(log); err != nil {
		return nil, fmt.Errorf("reading last log: %w", err)
	}

	return log, nil
}

// ReadLastSequence returns the last log sequence number from the given reader.
// Returns zero if no logs exist and validates the last log payload.
func ReadLastSequence(reader dal.PebbleReader) (uint64, error) {
	log, err := ReadLastLog(reader)
	if err != nil {
		return 0, err
	}

	if log == nil {
		return 0, nil
	}

	return log.GetSequence(), nil
}

// ReadLogHeadSequence returns the highest log key's sequence without resolving
// its payload. Returns zero if there are no logs.
func ReadLogHeadSequence(reader dal.PebbleReader) (uint64, error) {
	return readLastHistorySequence(reader, dal.SubHistoryLog)
}

func readLastHistorySequence(reader dal.PebbleReader, sub byte) (uint64, error) {
	lower := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, sub).Build()
	iter, err := dal.NewBoundedIter(reader, lower, dal.ZonePrefixUpperBound(dal.ZoneHistory, sub))
	if err != nil {
		return 0, fmt.Errorf("opening history sequence iterator for subzone %#x: %w", sub, err)
	}
	defer func() { _ = iter.Close() }()
	if !iter.Last() {
		return 0, iter.Error()
	}

	key := iter.Key()
	if len(key) != len(lower)+8 {
		return 0, fmt.Errorf("malformed history sequence key for subzone %#x: %d bytes", sub, len(key))
	}
	sequence := binary.BigEndian.Uint64(key[len(lower):])
	if sequence == 0 {
		return 0, fmt.Errorf("zero history sequence for subzone %#x", sub)
	}

	return sequence, nil
}

// ReadLogBySequence retrieves a log by its sequence number from the given reader.
func ReadLogBySequence(ctx context.Context, reader dal.PebbleReader, sequence uint64) (*commonpb.Log, error) {
	logs := NewLogReader(reader)
	defer func() { _ = logs.Close() }()

	return logs.ReadBySequence(ctx, sequence)
}

// LogReader resolves point reads from one reader, retaining the most recent
// audit record. Use one per ordered batch and close it before its reader.
type LogReader struct {
	reader dal.PebbleReader
	iter   *pebble.Iterator
	record auditLogPayloads
	// Only a range reference authorizes serving later reads from the record
	// without looking up their individual keys.
	indexedRange bool
}

func NewLogReader(reader dal.PebbleReader) *LogReader {
	return &LogReader{reader: reader}
}

func (r *LogReader) Close() error {
	if r.iter == nil {
		return nil
	}

	err := r.iter.Close()
	r.iter = nil
	r.indexedRange = false

	return err
}

func (r *LogReader) ReadBySequence(ctx context.Context, sequence uint64) (*commonpb.Log, error) {
	_, span := queryTracer.Start(ctx, "query.get_log",
		trace.WithAttributes(attribute.Int64("sequence", int64(sequence)))) // #nosec G115 -- The signed conversion is for the trace attribute only; the sequence remains unsigned.
	defer span.End()

	return r.read(sequence)
}

func (r *LogReader) read(sequence uint64) (*commonpb.Log, error) {
	log := new(commonpb.Log)
	if r.indexedRange && r.record.contains(sequence) {
		if err := r.record.decode(sequence, log); err != nil {
			return nil, err
		}
	} else if found, err := r.readFromIndex(sequence, log); !found || err != nil {
		return nil, err
	}
	if log.GetSequence() != sequence {
		return nil, fmt.Errorf("log at key %d carries sequence %d", sequence, log.GetSequence())
	}

	return log, nil
}

func (r *LogReader) readFromIndex(sequence uint64, log *commonpb.Log) (bool, error) {
	if r.iter == nil {
		var err error
		r.iter, err = openLogIndex(r.reader, 0)
		if err != nil {
			return false, err
		}
	}
	var key [10]byte
	key[0], key[1] = dal.ZoneHistory, dal.SubHistoryLog
	binary.BigEndian.PutUint64(key[2:], sequence)
	if !r.iter.SeekGE(key[:]) {
		return false, r.iter.Error()
	}
	end, err := logIndexSequence(r.iter.Key())
	if err != nil {
		return false, err
	}
	value, err := r.iter.ValueAndErr()
	if err != nil {
		return false, err
	}
	r.indexedRange = false
	if dal.IsLogRangeReference(value) {
		if err := r.record.loadIndexedRange(r.reader, end, value); err != nil {
			return false, err
		}
		r.indexedRange = true
		if !r.record.contains(sequence) {
			return false, nil
		}

		return true, r.record.decode(sequence, log)
	}
	if end != sequence {
		return false, nil
	}

	return true, r.record.decodePoint(r.reader, sequence, value, log)
}

func logIndexSequence(key []byte) (uint64, error) {
	if len(key) != 10 {
		return 0, fmt.Errorf("malformed log key of %d bytes", len(key))
	}

	return binary.BigEndian.Uint64(key[2:]), nil
}

// ledgerLogCursor iterates over pre-fetched global sequences and fetches full
// Log entries from its pinned Pebble reader on demand.
type ledgerLogCursor struct {
	logs *LogReader
	seqs []uint64
	pos  int
}

func (c *ledgerLogCursor) Next() (*commonpb.Log, error) {
	if c.pos >= len(c.seqs) {
		return nil, io.EOF
	}

	seq := c.seqs[c.pos]
	c.pos++

	// Log history is permanent: an indexed sequence missing from the log
	// zone is a consistency failure, never a legitimate miss.
	log, err := c.logs.read(seq)
	if err != nil {
		return nil, err
	}

	if log == nil {
		return nil, fmt.Errorf("log with sequence %d not found in Pebble", seq)
	}

	return log, nil
}

func (c *ledgerLogCursor) Close() error { return c.logs.Close() }

// ReadLedgerLogsCompiled returns a cursor over log entries using pre-compiled
// logID bytes from the Compile framework. It resolves logIDs → global sequences
// via the read index, then fetches the full Log from Pebble for each entry.
//
// Any structural inconsistency between the filter index (source of logIDs)
// and the per-ledger log index (lookup target) is surfaced as
// ErrIndexInconsistent rather than silently skipped — see #192. A
// truncated query result is worse than a clear error because the caller
// cannot tell it apart from a legitimate empty result.
func ReadLedgerLogsCompiled(
	_ context.Context,
	pebbleReader dal.PebbleReader,
	indexReader dal.PebbleGetter,
	ledgerName string,
	logIDs [][]byte,
) (cursor.Cursor[*commonpb.Log], error) {
	indexName := fmt.Sprintf("ledger-log[ledger=%s]", ledgerName)

	kb := dal.NewKeyBuilder()
	seqs := make([]uint64, 0, len(logIDs))

	for _, logIDBytes := range logIDs {
		if len(logIDBytes) != 8 {
			return nil, &domain.ErrIndexInconsistent{
				Index: indexName,
				Detail: fmt.Sprintf(
					"filter index produced a logID of unexpected length %d (want 8)",
					len(logIDBytes)),
			}
		}

		logID := binary.BigEndian.Uint64(logIDBytes)
		key := readstore.LedgerLogKey(kb, ledgerName, logID)

		v, closer, err := indexReader.Get(key)
		if err != nil {
			// Even pebble.ErrNotFound is suspect here: the filter index
			// produced this logID, so the per-ledger log index entry
			// should exist. A miss means the two are out of sync.
			return nil, &domain.ErrIndexInconsistent{
				Index: indexName,
				Detail: fmt.Sprintf(
					"reading per-ledger log index for logID=%d: %v",
					logID, err),
			}
		}

		if len(v) != 8 {
			_ = closer.Close()

			return nil, &domain.ErrIndexInconsistent{
				Index: indexName,
				Detail: fmt.Sprintf(
					"per-ledger log index value for logID=%d has unexpected length %d (want 8)",
					logID, len(v)),
			}
		}

		seqs = append(seqs, binary.BigEndian.Uint64(v))
		_ = closer.Close()
	}

	return &ledgerLogCursor{logs: NewLogReader(pebbleReader), seqs: seqs}, nil
}

// RawLogIterator walks logical log sequences, expanding each physical range
// row in order. A gap in the index stays a gap in the logical sequence stream.
type RawLogIterator struct {
	iter          *pebble.Iterator
	reader        dal.PebbleReader
	record        auditLogPayloads
	after         uint64
	sequence, end uint64
	value         []byte
	inRange       bool
	err           error
}

func (i *RawLogIterator) First() bool {
	return i.position(i.iter.First(), 0, false)
}

func (i *RawLogIterator) Last() bool {
	if !i.position(i.iter.Last(), 0, false) {
		return false
	}
	i.sequence = i.end

	return true
}

func (i *RawLogIterator) Next() bool {
	if !i.Valid() {
		return false
	}
	if i.sequence < i.end {
		i.sequence++

		return true
	}

	return i.position(i.iter.Next(), i.end, true)
}

func (i *RawLogIterator) position(valid bool, previous uint64, advancing bool) bool {
	if !valid || i.err != nil {
		return false
	}
	i.end, i.err = logIndexSequence(i.iter.Key())
	if i.err != nil {
		return false
	}
	i.value, i.err = i.iter.ValueAndErr()
	if i.err != nil {
		return false
	}
	i.sequence = i.end
	i.inRange = dal.IsLogRangeReference(i.value)
	if i.inRange {
		i.err = i.record.loadIndexedRange(i.reader, i.end, i.value)
		if i.err != nil {
			return false
		}
		i.sequence = i.record.first
		if advancing && i.sequence <= previous {
			i.err = fmt.Errorf("log range [%d, %d] overlaps previous key %d", i.sequence, i.end, previous)

			return false
		}
		if i.sequence <= i.after {
			i.sequence = i.after + 1
		}
	}

	return true
}

func (i *RawLogIterator) Valid() bool { return i.err == nil && i.iter.Valid() }

func (i *RawLogIterator) Sequence() uint64 { return i.sequence }

func (i *RawLogIterator) Error() error {
	if i.err != nil {
		return i.err
	}

	return i.iter.Error()
}

func (i *RawLogIterator) Close() error { return i.iter.Close() }

// DecodeLog resolves the current sequence into a fresh or reset log.
// Standalone and legacy values retain their sequences for checker diagnostics.
func (i *RawLogIterator) DecodeLog(log *commonpb.Log) error {
	if i.inRange {
		return i.record.decode(i.sequence, log)
	}

	return i.record.decodePoint(i.reader, i.sequence, i.value, log)
}

func openLogIndex(reader dal.PebbleReader, after uint64) (*pebble.Iterator, error) {
	kb := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog)
	upper := dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryLog)
	lower := upper
	if after != math.MaxUint64 {
		if after != 0 {
			kb.PutUint64(after + 1)
		}
		lower = kb.Build()
	}

	return dal.NewBoundedIter(reader, lower, upper)
}

// ReadLogsSinceRaw opens an iterator over log sequences strictly after
// afterSequence. The caller positions and closes the iterator.
func ReadLogsSinceRaw(_ context.Context, reader dal.PebbleReader, afterSequence uint64) (*RawLogIterator, error) {
	iter, err := openLogIndex(reader, afterSequence)
	if err != nil {
		return nil, fmt.Errorf("creating raw iterator for logs: %w", err)
	}

	return &RawLogIterator{iter: iter, reader: reader, after: afterSequence}, nil
}

// ReadLogsSince returns a cursor over global log entries strictly after the
// given sequence. Pass zero to start at the beginning.
func ReadLogsSince(ctx context.Context, reader dal.PebbleReader, afterSequence uint64, opts ...dal.ProtoCursorOption) (cursor.Cursor[*commonpb.Log], error) {
	ctx, span := queryTracer.Start(ctx, "query.list_logs")
	defer span.End()
	iter, err := ReadLogsSinceRaw(ctx, reader, afterSequence)
	if err != nil {
		return nil, err
	}

	return dal.NewDecodedProtoCursor(iter, iter.DecodeLog, opts...), nil
}
