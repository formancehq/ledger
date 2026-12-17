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
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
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
func ReadLogBySequence(ctx context.Context, reader dal.PebbleGetter, sequence uint64) (*commonpb.Log, error) {
	return NewLogReader(reader).ReadBySequence(ctx, sequence)
}

// LogReader resolves point reads from one reader, retaining the most recent
// audit record. Use one per ordered batch so logs from a single proposal share
// that lookup. A LogReader is not safe for concurrent use.
type LogReader struct {
	reader  dal.PebbleGetter
	audit   uint64
	first   uint64
	logs    [][]byte
	date    *commonpb.Timestamp
	compact bool
}

// NewLogReader binds a log reader to the lifetime of reader.
func NewLogReader(reader dal.PebbleGetter) *LogReader {
	return &LogReader{reader: reader}
}

func (r *LogReader) ReadBySequence(ctx context.Context, sequence uint64) (*commonpb.Log, error) {
	_, span := queryTracer.Start(ctx, "query.get_log",
		trace.WithAttributes(attribute.Int64("sequence", int64(sequence)))) // #nosec G115 -- The signed conversion is for the trace attribute only; the sequence remains unsigned.
	defer span.End()

	return r.read(sequence)
}

func (r *LogReader) read(sequence uint64) (*commonpb.Log, error) {
	key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(sequence).Build()
	value, err := dal.GetValue(r.reader, key)
	if err != nil || value == nil {
		return nil, err
	}
	log := &commonpb.Log{}
	if err := r.decode(sequence, value, log); err != nil {
		return nil, err
	}
	if log.GetSequence() != sequence {
		return nil, fmt.Errorf("log at key %d carries sequence %d", sequence, log.GetSequence())
	}

	return log, nil
}

func (r *LogReader) decode(sequence uint64, value []byte, log *commonpb.Log) error {
	raw, coords, err := r.resolve(sequence, value)
	if err != nil {
		return err
	}
	if err := log.UnmarshalVT(raw); err != nil {
		return fmt.Errorf("decoding log %d: %w", sequence, err)
	}

	return coords.Restore(log)
}

func (r *LogReader) resolve(sequence uint64, value []byte) ([]byte, auditpb.LogCoordinates, error) {
	coords := auditpb.LogCoordinates{Sequence: sequence}
	auditSequence, err := dal.DecodeLogReference(value)
	if err != nil {
		return nil, coords, err
	}
	if auditSequence == 0 {
		return value, coords, nil
	}
	if auditSequence != r.audit {
		header, effects, err := readAuditReference(r.reader, auditSequence)
		if err != nil {
			return nil, coords, err
		}
		logs, compact, err := readAuditEffectLogs(effects, nil)
		if err != nil {
			return nil, coords, fmt.Errorf("reading logs in audit record %d: %w", auditSequence, err)
		}
		first := header.GetSuccess().GetMinLogSequence()
		last := header.GetSuccess().GetMaxLogSequence()
		if first == 0 || last < first || len(logs) == 0 || last-first != uint64(len(logs))-1 {
			return nil, coords, fmt.Errorf("audit record %d has an inconsistent log range [%d, %d]", auditSequence, first, last)
		}
		r.audit, r.first, r.logs = auditSequence, first, logs
		r.date, r.compact = header.GetTimestamp(), compact
	}

	if sequence < r.first || sequence-r.first >= uint64(len(r.logs)) {
		return nil, coords, fmt.Errorf("audit record %d does not cover log %d", auditSequence, sequence)
	}
	coords.Date, coords.Compact = r.date, r.compact

	return r.logs[sequence-r.first], coords, nil
}

// ledgerLogCursor iterates over pre-fetched global sequences and fetches full
// Log entries from Pebble on demand. It holds no long-lived resources.
type ledgerLogCursor struct {
	logs LogReader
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

func (c *ledgerLogCursor) Close() error { return nil }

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

	return &ledgerLogCursor{logs: LogReader{reader: pebbleReader}, seqs: seqs}, nil
}

// RawLogIterator iterates log keys and resolves their payloads on demand.
// It caches the most recent audit record so a sequential scan only fetches
// each record once.
type RawLogIterator struct {
	iter *pebble.Iterator
	logs LogReader
}

func (i *RawLogIterator) First() bool            { return i.iter.First() }
func (i *RawLogIterator) Last() bool             { return i.iter.Last() }
func (i *RawLogIterator) Next() bool             { return i.iter.Next() }
func (i *RawLogIterator) SeekGE(key []byte) bool { return i.iter.SeekGE(key) }
func (i *RawLogIterator) Valid() bool            { return i.iter.Valid() }
func (i *RawLogIterator) Key() []byte            { return i.iter.Key() }
func (i *RawLogIterator) Error() error           { return i.iter.Error() }
func (i *RawLogIterator) Close() error           { return i.iter.Close() }

// DecodeLog resolves the current key into a fresh or reset log. Standalone
// and legacy values retain their stored sequences for checker diagnostics.
func (i *RawLogIterator) DecodeLog(log *commonpb.Log) error {
	key := i.Key()
	if len(key) != 10 {
		return fmt.Errorf("malformed log key of %d bytes", len(key))
	}
	value, err := i.iter.ValueAndErr()
	if err != nil {
		return err
	}

	return i.logs.decode(binary.BigEndian.Uint64(key[2:]), value, log)
}

// ReadLogsSinceRaw opens an iterator over log sequences strictly after
// afterSequence. The caller positions and closes the iterator.
func ReadLogsSinceRaw(_ context.Context, reader dal.PebbleReader, afterSequence uint64) (*RawLogIterator, error) {
	kb := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog)
	upper := dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryLog)
	lower := upper
	if afterSequence != math.MaxUint64 {
		if afterSequence != 0 {
			kb.PutUint64(afterSequence + 1)
		}
		lower = kb.Build()
	}

	iter, err := dal.NewBoundedIter(reader, lower, upper)
	if err != nil {
		return nil, fmt.Errorf("creating raw iterator for logs: %w", err)
	}

	return &RawLogIterator{iter: iter, logs: LogReader{reader: reader}}, nil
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
