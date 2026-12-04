package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// idempotencyExpectations is local to the audit walk. Empty values mark
// frozen rows in the snapshot; only verified audit entries can fill them in.
type idempotencyExpectations struct {
	index *frozenOutcomeIndex
}

func (s *idempotencyExpectations) Close() error {
	if s.index == nil {
		return nil
	}

	return s.index.Close()
}

// Include the freeze timestamp so an older occurrence of a reused key
// cannot supply the outcome for the current freeze.
func idempotencyScratchKey(hash []byte, createdAt uint64) [frozenKeyBytes]byte {
	var key [frozenKeyBytes]byte
	copy(key[:16], hash)
	binary.BigEndian.PutUint64(key[16:], createdAt)

	return key
}

func (s *idempotencyExpectations) collectLive(ctx context.Context, reader dal.PebbleReader) (retErr error) {
	iter, err := openPrimaryScan(reader, []byte{dal.ZoneIdempotency, dal.SubIdempKeys},
		dal.ZonePrefixUpperBound(dal.ZoneIdempotency, dal.SubIdempKeys))
	if err != nil {
		return fmt.Errorf("scanning idempotency keys: %w", err)
	}
	defer func() {
		retErr = errors.Join(retErr, iter.Close())
	}()

	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}

		// The comparison emits the finding for malformed physical keys.
		key := iter.Key()
		if len(key) != 2+16 {
			continue
		}
		var stored commonpb.IdempotencyKeyValue
		value, err := iter.ValueAndErr()
		if err != nil {
			return fmt.Errorf("reading frozen idempotency value: %w", err)
		}
		if err := stored.UnmarshalVT(value); err != nil {
			return fmt.Errorf("unmarshalling idempotency value: %w", err)
		}
		if s.index == nil {
			s.index, err = openFrozenOutcomeIndex()
			if err != nil {
				return err
			}
		}
		scratchKey := idempotencyScratchKey(key[2:], stored.GetCreatedAt())
		if err := s.index.appendKey(scratchKey); err != nil {
			return fmt.Errorf("marking live idempotency key: %w", err)
		}
	}

	if err := iter.Error(); err != nil {
		return fmt.Errorf("iterating idempotency keys: %w", err)
	}
	if s.index != nil {
		return s.index.seal()
	}

	return nil
}

func (s *idempotencyExpectations) observe(entry *auditpb.AuditEntry, items []*auditpb.AuditItem) error {
	key := entry.GetIdempotency().GetKey()
	if s.index == nil || key == "" {
		return nil
	}

	scratchKey := idempotencyScratchKey(state.HashIdempotencyKey(key).Bytes(), entry.GetTimestamp().GetData())
	slot, err := s.index.find(scratchKey)
	if err != nil {
		return fmt.Errorf("looking up live idempotency key: %w", err)
	}
	if slot < 0 {
		return nil
	}

	value, ok := state.IdempotencyValueFromAudit(entry, items)
	if !ok {
		return nil
	}
	data, err := value.MarshalVT()
	if err != nil {
		return fmt.Errorf("marshalling expected idempotency outcome: %w", err)
	}
	if err := s.index.put(slot, data); err != nil {
		return fmt.Errorf("writing expected idempotency outcome: %w", err)
	}

	return nil
}

func readExpectedIdempotency(scan *frozenOutcomeScan, key [frozenKeyBytes]byte) (*commonpb.IdempotencyKeyValue, error) {
	if scan == nil {
		return nil, nil
	}

	data, err := scan.next(key)
	if err != nil {
		return nil, fmt.Errorf("reading expected idempotency outcome: %w", err)
	}

	if len(data) == 0 {
		return nil, nil
	}
	var value commonpb.IdempotencyKeyValue
	if err := value.UnmarshalVT(data); err != nil {
		return nil, fmt.Errorf("unmarshalling expected idempotency outcome: %w", err)
	}

	return &value, nil
}

// compareIdempotencyOutcomes scans the frozen idempotency entries
// (SubIdempKeys) and verifies each against the outcome re-derived from the
// hash-chained audit entry that wrote it. A divergence is a tampered replay
// cache — left unchecked, a duplicate caller would replay an arbitrary error or
// wrong log range while Check() passed.
//
// Entries are matched by (key hash, created_at). `expected` is complete: the
// whole audit range is re-derived, and every freeze is written by the same
// apply as its audit entry. A stored entry matching no freeze is therefore a
// tampered created_at or a fabricated entry and is reported. When no entry was
// verified, including the legitimately empty audit range, the expectation is
// complete and every stored outcome must match one of its entries.
//
// This pass verifies the INTEGRITY of the entries that are stored — it does not
// detect a DELETED entry. A frozen outcome that is simply absent cannot be
// distinguished from one legitimately evicted at its TTL: eviction is applied by
// IdempotencyEviction, which writes no audit record (see applyIdempotencyEviction),
// so the audit log cannot prove an entry "should still be there". Detecting a
// deleted entry (which would let a retry re-execute instead of replay) is a
// separate concern out of scope here.
//
// Threat model: the check targets an actor with direct disk/Pebble write access
// to a follower's store, which is where SubIdempKeys lives. The audit entries
// that anchor the expectation are hash-chain-verified above.
func (c *Checker) compareIdempotencyOutcomes(
	reader dal.PebbleReader,
	expected *idempotencyExpectations,
	hasVerifiedRange bool,
	callback func(*servicepb.CheckStoreEvent),
) error {
	iter, err := openPrimaryScan(reader, []byte{dal.ZoneIdempotency, dal.SubIdempKeys},
		dal.ZonePrefixUpperBound(dal.ZoneIdempotency, dal.SubIdempKeys))
	if err != nil {
		return fmt.Errorf("scanning idempotency keys: %w", err)
	}

	defer func() { _ = iter.Close() }()

	var scan *frozenOutcomeScan
	if expected != nil && expected.index != nil {
		scan = expected.index.scan()
	}
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != 2+16 {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_IDEMPOTENCY_MISMATCH,
				fmt.Sprintf("malformed frozen idempotency key %x: expected %d bytes, got %d", key, 2+16, len(key)),
				0, "", "", "",
			))

			continue
		}

		var stored commonpb.IdempotencyKeyValue
		value, err := iter.ValueAndErr()
		if err != nil {
			return fmt.Errorf("reading frozen idempotency value: %w", err)
		}
		if err := stored.UnmarshalVT(value); err != nil {
			return fmt.Errorf("unmarshalling idempotency value: %w", err)
		}

		exp, err := readExpectedIdempotency(scan, idempotencyScratchKey(key[2:], stored.GetCreatedAt()))
		if err != nil {
			return err
		}
		if exp == nil {
			// No matching freeze. `expected` is complete over the verified
			// range, so a miss is a tampered created_at or a fabricated
			// entry.
			if hasVerifiedRange {
				callback(errorEvent(
					servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_IDEMPOTENCY_MISMATCH,
					fmt.Sprintf("frozen idempotency outcome (created_at=%d) has no matching audit entry — tampered created_at or fabricated entry",
						stored.GetCreatedAt()),
					0, "", "", "",
				))
			}

			continue
		}

		if msg := idempotencyMismatch(&stored, exp); msg != "" {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_IDEMPOTENCY_MISMATCH,
				fmt.Sprintf("frozen idempotency outcome (created_at=%d) diverges from its audit entry: %s",
					stored.GetCreatedAt(), msg),
				0, "", "", "",
			))
		}
	}

	// Pebble reports errors encountered while advancing or reading an iterator
	// through Iterator.Error after Valid becomes false. Treat that state as a
	// failed verification: an iterator that stopped early must never be
	// mistaken for a clean end-of-range scan.
	if err := iter.Error(); err != nil {
		return fmt.Errorf("iterating idempotency keys: %w", err)
	}
	if scan != nil {
		return scan.checkEOF()
	}

	return nil
}

// idempotencyMismatch returns a human-readable reason the stored frozen outcome
// diverges from the audit-derived expectation, or "" when they agree.
func idempotencyMismatch(stored *commonpb.IdempotencyKeyValue, exp *commonpb.IdempotencyKeyValue) string {
	if !bytes.Equal(stored.GetHash(), exp.GetHash()) {
		return fmt.Sprintf("proposal hash %x does not match audit-derived %x", stored.GetHash(), exp.GetHash())
	}

	if stored.GetExpiresAt() != exp.GetExpiresAt() {
		return fmt.Sprintf("expires_at %d does not match audit-derived %d", stored.GetExpiresAt(), exp.GetExpiresAt())
	}

	if failure := exp.GetFailure(); failure != nil {
		f := stored.GetFailure()
		if f != nil {
			if _, err := domain.FailureFactsFromDetails(f.GetDetails()); err != nil {
				return fmt.Sprintf("stored invalid typed failure details: %v", err)
			}
		}
		switch {
		case f == nil:
			return "stored a success outcome where the audit recorded a failure"
		case f.GetReason() != failure.GetReason():
			return fmt.Sprintf("failure reason %s does not match audit %s", f.GetReason(), failure.GetReason())
		case f.GetCode() != failure.GetCode():
			return "failure code does not match the audit"
		case !metadataEqual(f.GetFacts(), failure.GetFacts()):
			return "failure facts do not match the audit"
		default:
			return ""
		}
	}

	switch {
	case stored.GetFailure() != nil:
		return "stored a failure outcome where the audit recorded a success"
	case stored.GetFirstLogSequence() != exp.GetFirstLogSequence() || stored.GetLogCount() != exp.GetLogCount():
		return fmt.Sprintf("log range (first=%d count=%d) does not match audit (first=%d count=%d)",
			stored.GetFirstLogSequence(), stored.GetLogCount(), exp.GetFirstLogSequence(), exp.GetLogCount())
	default:
		return ""
	}
}

// metadataEqual compares two fact maps treating nil and empty as equal.
// Protobuf can decode an empty map as nil in either failure projection.
func metadataEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}

	for k, v := range a {
		if b[k] != v {
			return false
		}
	}

	return true
}
