package readstore

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ErrReadIndexUnavailable identifies failures confined to the optional seed.
// Errors reading primary history must never authorize a primary-only retry.
var ErrReadIndexUnavailable = errors.New("read index unavailable")

func unavailableSeed(err error) error {
	return fmt.Errorf("%w: %w", ErrReadIndexUnavailable, err)
}

// ValidateBackupSeed checks the immutable read-index checkpoint against its
// paired primary checkpoint. A newer primary could conceal a seed that
// already covers history absent from the paired checkpoint. A lagging seed
// is valid.
func ValidateBackupSeed(ctx context.Context, dir string, logger logging.Logger, primary dal.PebbleGetter, maxLogSequence, maxAuditSequence uint64) (retErr error) {
	db, err := openSeed(dir, logger, true)
	if err != nil {
		return unavailableSeed(err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			if retErr == nil {
				retErr = unavailableSeed(closeErr)
			} else {
				retErr = errors.Join(retErr, closeErr)
			}
		}
	}()

	return validateSeed(ctx, db, primary, maxLogSequence, maxAuditSequence)
}

// PrepareRestoreSeed prepares a private, downloaded read-index checkpoint for
// use by a new cluster. Call before publishing the directory. Native cursors,
// event stamps and backfill state use portable history sequences. Aggregate and
// per-field Raft certificates apply only in the source cluster and must disappear
// before the shared worker can certify the destination's complete restored head.
func PrepareRestoreSeed(ctx context.Context, dir string, logger logging.Logger, primary dal.PebbleGetter, maxLogSequence, maxAuditSequence uint64) (retErr error) {
	db, err := openSeed(dir, logger, false)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, db.Close()) }()

	if err := validateSeed(ctx, db, primary, maxLogSequence, maxAuditSequence); err != nil {
		return err
	}

	batch := dal.NewWriteSessionFromDB(db)
	defer func() { retErr = errors.Join(retErr, batch.Cancel()) }()
	for _, key := range [][]byte{ReadRaftProgressKey(), AuditRaftProgressKey()} {
		if err := batch.DeleteKey(key); err != nil {
			return fmt.Errorf("deleting source projection certificate: %w", err)
		}
	}
	for field := AuditFieldOutcome; field <= AuditFieldIdempotencyKey; field++ {
		state, err := ReadAuditFieldState(db, field)
		if err != nil {
			return err
		}
		if state.AppliedIndex == 0 {
			continue
		}
		state.AppliedIndex = 0
		if err := WriteAuditFieldState(batch, field, state); err != nil {
			return fmt.Errorf("clearing source audit field %d certificate: %w", field, err)
		}
	}
	if err := batch.Commit(); err != nil {
		return fmt.Errorf("clearing source projection certificates: %w", err)
	}
	// The read store disables WAL. Make the deletion durable before returning
	// the prepared directory to the restore publisher.
	if err := db.Flush(); err != nil {
		return fmt.Errorf("flushing restored projection certificates: %w", err)
	}

	return nil
}

func openSeed(dir string, logger logging.Logger, readOnly bool) (*pebble.DB, error) {
	// This short-lived open touches a handful of keys; bound table metadata as
	// for dal.OpenReadOnly so a multi-TB backup doesn't warm a second cache.
	db, err := pebble.Open(dir, &pebble.Options{
		Comparer:         ReadStoreComparer,
		Logger:           dal.NewPebbleLogger(logger),
		MaxOpenFiles:     32,
		ReadOnly:         readOnly,
		DisableWAL:       !readOnly,
		ErrorIfNotExists: true,
		// Staging changes only certificate metadata. Do not compact the backup or
		// wait for a disabled compactor if its existing L0 exceeds the normal
		// live write-stall threshold when Flush rotates this one memtable.
		L0StopWritesThreshold:       math.MaxInt,
		DisableAutomaticCompactions: true,
	})
	if err != nil {
		return nil, fmt.Errorf("opening read-index seed: %w", err)
	}

	return db, nil
}

func validateSeed(ctx context.Context, seed, primary dal.PebbleGetter, maxLogSequence, maxAuditSequence uint64) error {
	log, err := seedAnchor[*commonpb.Log](seed, primary, progressCursor, "log", dal.SubHistoryLog, maxLogSequence)
	if err != nil {
		return err
	}
	audit, err := seedAnchor[*auditpb.AuditEntry](seed, primary, businessAuditCursor, "audit", dal.SubHistoryAudit, maxAuditSequence)
	if err != nil {
		return err
	}
	// The shared worker commits whole audit entries with their log watermark.
	// Refusals and successes without logs advance only the audit cursor.
	if audit == nil && log != nil {
		return unavailableSeed(errors.New("read-index seed: log watermark without a shared audit cursor"))
	}
	// Walk only the trailing run of entries without logs. The last entry
	// that emitted logs determines the exact watermark for this prefix.
	for audit != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		first, last := audit.GetSuccess().GetMinLogSequence(), audit.GetSuccess().GetMaxLogSequence()
		if first != 0 || last != 0 {
			if first == 0 || last < first {
				return fmt.Errorf("read-index seed: audit %d has invalid log range [%d, %d]", audit.GetSequence(), first, last)
			}
			if last != log.GetSequence() {
				return unavailableSeed(fmt.Errorf("read-index seed: audit %d ends at log %d, inconsistent with log watermark %d", audit.GetSequence(), last, log.GetSequence()))
			}

			return nil
		}
		if audit.GetSuccess() == nil && audit.GetFailure() == nil {
			return fmt.Errorf("read-index seed: audit %d has no outcome", audit.GetSequence())
		}
		if audit.GetSequence() == 1 {
			break
		}
		audit, err = seedRecord[*auditpb.AuditEntry](primary, "audit", dal.SubHistoryAudit, audit.GetSequence()-1)
		if err != nil {
			return err
		}
	}
	if log != nil {
		return unavailableSeed(fmt.Errorf("read-index seed: audit prefix has no logs, inconsistent with log watermark %d", log.GetSequence()))
	}

	return nil
}

type seedHistoryRecord interface {
	proto.Message
	GetSequence() uint64
}

// A nonzero position must reference a record in the paired primary checkpoint.
func seedAnchor[T seedHistoryRecord](seed, primary dal.PebbleGetter, cursor Uint64Cursor, name string, sub byte, head uint64) (T, error) {
	var zero T
	seq, err := cursor.Read(seed)
	if err != nil {
		return zero, unavailableSeed(fmt.Errorf("reading read-index seed %s cursor: %w", name, err))
	}
	if seq == 0 {
		return zero, nil
	}
	if seq > head {
		return zero, unavailableSeed(fmt.Errorf("read-index seed: %s cursor %d exceeds full checkpoint head %d", name, seq, head))
	}

	return seedRecord[T](primary, name, sub, seq)
}

func seedRecord[T seedHistoryRecord](primary dal.PebbleGetter, name string, sub byte, seq uint64) (T, error) {
	var zero T
	key := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, sub).PutUint64(seq).Build()
	row, err := dal.ReadProto[T](primary, key)
	if err != nil {
		return zero, fmt.Errorf("reading full checkpoint %s at sequence %d: %w", name, seq, err)
	}
	// As in query.readLogByKey, appendLogRows stores the sequence in the
	// key alone. Preserve explicit values so mismatches still fail below.
	if log, ok := any(row).(*commonpb.Log); ok && log != nil && log.GetSequence() == 0 {
		log.Sequence = seq
	}
	// Generated GetSequence returns zero for an absent row.
	if row.GetSequence() != seq {
		return zero, fmt.Errorf("read-index seed: %s cursor %d has no matching record in full checkpoint", name, seq)
	}

	return row, nil
}
