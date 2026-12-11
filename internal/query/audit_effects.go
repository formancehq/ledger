package query

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ErrAuditLogIntegrity identifies invalid committed audit data. Iterator
// failures and cancellation retain their original error classification.
var ErrAuditLogIntegrity = errors.New("invalid committed audit effects")

// MissingAuditLogError means the audit header references a log key that is absent.
type MissingAuditLogError struct {
	AuditSequence uint64
	LogSequence   uint64
}

func (e *MissingAuditLogError) Error() string {
	return fmt.Sprintf("audit entry %d references missing log %d", e.AuditSequence, e.LogSequence)
}

// AuditLogReader resolves the log payloads of each audit entry from the same
// pinned primary snapshot as its header. Only the audit cursor owns progress.
type AuditLogReader struct {
	reader dal.PebbleReader
	iter   *pebble.Iterator
}

func NewAuditLogReader(reader dal.PebbleReader) *AuditLogReader {
	return &AuditLogReader{reader: reader}
}

func (r *AuditLogReader) Close() error {
	if r.iter == nil {
		return nil
	}

	return r.iter.Close()
}

// Read returns authenticated logs in sequence order.
func (r *AuditLogReader) Read(ctx context.Context, entry *auditpb.AuditEntry) ([]*commonpb.Log, error) {
	var logs []*commonpb.Log
	if err := r.walk(ctx, entry, func(sequence uint64, value []byte) error {
		log := &commonpb.Log{}
		if err := log.UnmarshalVT(value); err != nil {
			return err
		}
		if err := (auditpb.LogCoordinates{Sequence: sequence}).Restore(log); err != nil {
			return err
		}
		logs = append(logs, log)

		return nil
	}); err != nil {
		return nil, err
	}

	return logs, nil
}

// Verify checks the committed effects against the chain-bound digest.
func (r *AuditLogReader) Verify(ctx context.Context, entry *auditpb.AuditEntry) error {
	return r.walk(ctx, entry, nil)
}

func (r *AuditLogReader) walk(ctx context.Context, entry *auditpb.AuditEntry, visit func(uint64, []byte) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if entry == nil {
		return fmt.Errorf("%w: missing audit header", ErrAuditLogIntegrity)
	}
	success := entry.GetSuccess()
	first, last := success.GetMinLogSequence(), success.GetMaxLogSequence()
	switch {
	case first == 0 && last == 0:
		if len(entry.GetEffectsHash()) != 0 {
			return fmt.Errorf("%w: audit entry %d has a digest without committed effects", ErrAuditLogIntegrity, entry.GetSequence())
		}

		return nil
	case success == nil || (first == 0 && last != 0) || last < first:
		return fmt.Errorf("%w: audit entry %d has an inconsistent committed log range", ErrAuditLogIntegrity, entry.GetSequence())
	}

	digest := sha256.New()
	if first != 0 {
		if r.iter == nil {
			var err error
			r.iter, err = openLogIndex(r.reader, 0)
			if err != nil {
				return err
			}
		}

		var buf [dal.BucketPrefixSize + 2 + 8]byte
		key := dal.AppendBucketPrefix(buf[:0], dal.InitialBucketID)
		key = append(key, dal.BucketZoneHistory, dal.SubHistoryLog)
		key = binary.BigEndian.AppendUint64(key, first)
		valid := r.iter.SeekGE(key)
		for sequence := first; ; sequence++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !valid {
				if err := r.iter.Error(); err != nil {
					return err
				}
			} else {
				found, err := logIndexSequence(r.iter.Key())
				if err != nil {
					return fmt.Errorf("%w: %w", ErrAuditLogIntegrity, err)
				}
				valid = found == sequence
			}
			if !valid {
				return fmt.Errorf("%w: %w", ErrAuditLogIntegrity, &MissingAuditLogError{AuditSequence: entry.GetSequence(), LogSequence: sequence})
			}
			value, err := r.iter.ValueAndErr()
			if err != nil {
				return err
			}
			auditpb.AppendLogToDigest(digest, value)
			if visit != nil {
				if err := visit(sequence, value); err != nil {
					return fmt.Errorf("%w: decoding log %d for audit entry %d: %w", ErrAuditLogIntegrity, sequence, entry.GetSequence(), err)
				}
			}
			if sequence == last {
				break
			}
			valid = r.iter.Next()
		}
	}
	if !bytes.Equal(digest.Sum(nil), entry.GetEffectsHash()) {
		return fmt.Errorf("%w: audit entry %d committed effects digest mismatch", ErrAuditLogIntegrity, entry.GetSequence())
	}

	return nil
}
