package query

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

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
	return readLastLog(reader, true)
}

func readLastLog(reader dal.PebbleReader, materialize bool) (_ *commonpb.Log, retErr error) {
	iter, err := ReadLogsSinceRaw(context.Background(), reader, 0)
	if err != nil {
		return nil, fmt.Errorf("reading last log: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, iter.Close()) }()
	if !iter.Last() {
		return nil, iter.Error()
	}
	value, err := iter.ValueAndErr()
	if err != nil {
		return nil, fmt.Errorf("reading last log: %w", err)
	}
	log := new(commonpb.Log)
	if err := NewLogDecoder(reader).decode(context.Background(), iter.Key(), value, log, materialize); err != nil {
		return nil, fmt.Errorf("reading last log: %w", err)
	}

	return log, nil
}

// ReadLastSequence returns the last log sequence number from the given reader.
// Returns 0 if no logs exist. Validates split fields without assembling them.
func ReadLastSequence(reader dal.PebbleReader) (uint64, error) {
	log, err := readLastLog(reader, false)
	if err != nil {
		return 0, err
	}

	if log == nil {
		return 0, nil
	}

	return log.GetSequence(), nil
}

// ReadLogBySequence retrieves a log by its sequence number from the given reader.
func ReadLogBySequence(ctx context.Context, reader dal.PebbleReader, sequence uint64) (_ *commonpb.Log, retErr error) {
	_, span := queryTracer.Start(ctx, "query.get_log",
		trace.WithAttributes(attribute.Int64("sequence", int64(sequence)))) // #nosec G115 -- The signed conversion is for the trace attribute only; the sequence remains unsigned.
	defer span.End()

	kb := dal.NewKeyBuilder()
	kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).
		PutUint64(sequence)

	key := kb.Build()
	value, closer, err := reader.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("getting system log by sequence: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, closer.Close()) }()
	log := new(commonpb.Log)
	if err := NewLogDecoder(reader).Decode(ctx, key, value, log); err != nil {
		return nil, fmt.Errorf("getting system log by sequence: %w", err)
	}

	return log, nil
}

// ledgerLogCursor iterates over pre-fetched global sequences and fetches full
// Log entries from Pebble on demand. It holds no long-lived resources.
type ledgerLogCursor struct {
	ctx    context.Context
	pebble dal.PebbleReader
	seqs   []uint64
	pos    int
}

func (c *ledgerLogCursor) Next() (*commonpb.Log, error) {
	if c.pos >= len(c.seqs) {
		return nil, io.EOF
	}

	seq := c.seqs[c.pos]
	c.pos++

	// Log history is permanent: an indexed sequence missing from the log
	// zone is a consistency failure, never a legitimate miss.
	log, err := ReadLogBySequence(c.ctx, c.pebble, seq)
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
	ctx context.Context,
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

	return &ledgerLogCursor{ctx: ctx, pebble: pebbleReader, seqs: seqs}, nil
}

// ReadLogsSinceRaw returns a raw Pebble iterator for logs after the given
// sequence. The caller receives raw key/value bytes without proto
// deserialization and is responsible for closing the iterator.
// Call First to position the iterator. Values may be split manifests.
func ReadLogsSinceRaw(_ context.Context, reader dal.PebbleReader, afterSequence uint64) (*pebble.Iterator, error) {
	kb := dal.NewKeyBuilder()
	kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog)

	if afterSequence > 0 {
		kb.PutUint64(afterSequence + 1)
	}

	lowerBound := kb.Build()

	upperBound := dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryLog)

	iter, err := dal.NewBoundedIter(reader, lowerBound, upperBound)
	if err != nil {
		return nil, fmt.Errorf("creating raw iterator for logs: %w", err)
	}

	return iter, nil
}

// ReadLogsSince returns a cursor over global log entries after the given sequence from the given reader.
// Pass afterSequence=0 to return all log entries.
func ReadLogsSince(ctx context.Context, reader dal.PebbleReader, afterSequence uint64, opts ...dal.ProtoCursorOption) (cursor.Cursor[*commonpb.Log], error) {
	_, span := queryTracer.Start(ctx, "query.list_logs")
	defer span.End()

	iter, err := ReadLogsSinceRaw(ctx, reader, afterSequence)
	if err != nil {
		return nil, err
	}
	decoder := NewLogDecoder(reader)

	return dal.NewDecodingProtoCursor(iter, func(key, value []byte, into *commonpb.Log) error {
		return decoder.Decode(ctx, key, value, into)
	}, opts...), nil
}
