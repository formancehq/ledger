package readstore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ErrAuditProjectionUnavailable reports that an audit progress wait cannot
// complete because the local projection is disabled. Rebuilding is transient:
// waiters remain parked until the projection is ready again and has certified
// their horizon.
var ErrAuditProjectionUnavailable = errors.New("audit projection unavailable")

// ErrAuditProjectionFailed reports a steady-state local audit indexing error.
// The worker keeps retrying, but an in-flight checkpoint must remain
// unavailable and release the normal indexer rather than blocking its tail.
var ErrAuditProjectionFailed = errors.New("audit projection failed")

// ReadAuditProgress returns the last indexed audit sequence (0 if unset).
func (s *Store) ReadAuditProgress() (uint64, error) {
	return auditCursor.Read(s.db)
}

// LastIndexedAuditSequence returns the last indexed audit sequence (read-only).
// It is the audit-index counterpart of LastIndexedSequence: the log index and
// the audit index advance independently, so a filtered audit read must gate on
// this cursor, not on the log-index cursor.
func (s *Store) LastIndexedAuditSequence() (uint64, error) {
	return s.ReadAuditProgress()
}

// WaitForAuditSequence blocks until the native audit-index cursor reaches
// minSeq or the context is cancelled. Query consistency uses
// WaitForAuditRaftProgress instead; this primitive remains available for
// native-cursor lifecycle checks and tests. It shares progressMu/progressCond
// with the certified-progress and checkpoint waiters, and the audit indexer
// calls NotifyProgress after committing each audit-index batch.
//
// The cancellation broadcast is issued while holding progressMu (mirroring
// WaitForCheckpoint): the wait loop holds progressMu across both the ctx.Err()
// check and cond.Wait(), and Wait atomically releases the lock only once parked,
// so a cancellation broadcast can never slip between the check and the park.
func (s *Store) WaitForAuditSequence(ctx context.Context, minSeq uint64) error {
	// Fast path: already caught up.
	cur, err := s.LastIndexedAuditSequence()
	if err != nil {
		return fmt.Errorf("reading audit index progress: %w", err)
	}

	if cur >= minSeq {
		return nil
	}

	done := make(chan struct{})
	defer close(done)

	go func() {
		select {
		case <-ctx.Done():
			s.progressMu.Lock()
			s.progressCond.Broadcast()
			s.progressMu.Unlock()
		case <-done:
		}
	}()

	s.progressMu.Lock()
	defer s.progressMu.Unlock()

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		cur, err = s.LastIndexedAuditSequence()
		if err != nil {
			return fmt.Errorf("reading audit index progress: %w", err)
		}

		if cur >= minSeq {
			return nil
		}

		s.progressCond.Wait()
	}
}

// WriteAuditProgress persists the audit indexing cursor in the batch.
func (s *Store) WriteAuditProgress(batch *dal.WriteSession, sequence uint64) error {
	return auditCursor.Write(batch, sequence)
}

// ReadAuditRaftProgress returns the fixed Raft horizon certified by the audit
// projection. It does not replace the native audit cursor used for folding.
func (s *Store) ReadAuditRaftProgress() (uint64, error) {
	return auditRaftCursor.Read(s.db)
}

// ReadAuditRaftProgressFrom is the snapshot-aware certificate read.
func (s *Store) ReadAuditRaftProgressFrom(reader dal.PebbleGetter) (uint64, error) {
	return auditRaftCursor.Read(reader)
}

// WriteAuditRaftProgress publishes the audit causal certificate atomically
// with the final native batch for the target horizon.
func (s *Store) WriteAuditRaftProgress(batch *dal.WriteSession, appliedIndex uint64) error {
	return auditRaftCursor.Write(batch, appliedIndex)
}

// WaitForAuditRaftProgress blocks until the audit projection has certified H.
func (s *Store) WaitForAuditRaftProgress(ctx context.Context, horizon uint64) error {
	_, err := s.WaitForAuditRaftProgressGeneration(ctx, horizon)

	return err
}

// WaitForAuditRaftProgressGeneration observes the certificate and the lifecycle
// generation under the same lock. Checkpoint publication validates the returned
// generation again after taking the snapshot.
func (s *Store) WaitForAuditRaftProgressGeneration(ctx context.Context, horizon uint64) (uint64, error) {
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			s.progressMu.Lock()
			s.progressCond.Broadcast()
			s.progressMu.Unlock()
		case <-done:
		}
	}()

	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if s.auditDisabled {
			return 0, ErrAuditProjectionUnavailable
		}
		if s.auditFailed {
			return 0, ErrAuditProjectionFailed
		}
		if s.auditRebuilding {
			s.progressCond.Wait()

			continue
		}

		progress, err := s.ReadAuditRaftProgress()
		if err != nil {
			return 0, fmt.Errorf("reading audit projection Raft progress: %w", err)
		}
		if progress >= horizon {
			return s.auditGeneration, nil
		}

		s.progressCond.Wait()
	}
}

// DropAuditIndexInBatch stages deletion of every audit-index key (but NOT the
// cursor) into batch so a rebuild can repopulate from scratch. The caller owns
// the commit, allowing the drop to be made atomic with a cursor reset.
func (s *Store) DropAuditIndexInBatch(batch *dal.WriteSession) error {
	start := AuditIndexPrefix()
	if err := batch.DeleteRange(start, prefixUpperBound(start), nil); err != nil {
		return fmt.Errorf("dropping audit index: %w", err)
	}

	return nil
}

// DropAuditIndex removes every audit-index key (but NOT the cursor) so a
// rebuild can repopulate from scratch.
func (s *Store) DropAuditIndex() error {
	batch := s.NewBatch()
	defer func() { _ = batch.Cancel() }()
	if err := s.DropAuditIndexInBatch(batch); err != nil {
		return err
	}

	return batch.Commit()
}

// prefixUpperBound returns the smallest key strictly greater than every key
// that has prefix as a prefix (the standard exclusive bound for a prefix scan).
// Returns nil when prefix is all 0xFF, meaning "no upper bound".
//
// Thin alias over dal.PrefixUpperBound, kept so the readstore call sites read
// unqualified. The rule it encodes — never bound a prefix scan with a run of
// 0xFF bytes, because Pebble's upper bound is exclusive and such a bound drops
// the row at the top of the suffix space — belongs to the key layer, and the
// readstore's copy of it predated the DAL's.
func prefixUpperBound(prefix []byte) []byte {
	return dal.PrefixUpperBound(prefix)
}

// auditSeqsForPrefix iterates the half-open range [lower, upper) and extracts
// the trailing 8-byte big-endian audit sequence from each key, deduplicated.
//
// A single audit entry can produce several keys carrying the same sequence
// within one scan range — match-any fields emit one key per value (e.g. one
// AuditFieldLogSeq key per item, or one AuditFieldLedger key per ledger). The
// caller wants each matching entry once, so duplicates are collapsed. They are
// not necessarily adjacent (keys sort by value then seq, so the same seq can
// appear at different value positions), hence a seen-set rather than a
// previous-value comparison. Results are sorted ascending by sequence.
//
// exactLen, when non-zero, restricts matching to keys of exactly that byte
// length. String-valued fields are indexed as [field][value\x00][seq BE8] and
// scanned by the prefix [field][value\x00]; without the length guard a lookup
// for "alice" would also match a value indexed as "alice\x00evil" (whose key
// shares the prefix). Fixed-width fields (uint64, byte) pass exactLen=0 since
// their value segment cannot be a prefix of a longer value.
func auditSeqsForPrefix(reader dal.PebbleReader, lower, upper []byte, exactLen int) ([]uint64, error) {
	iter, err := reader.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, fmt.Errorf("creating audit index iterator: %w", err)
	}
	defer func() { _ = iter.Close() }()

	var seqs []uint64
	seen := make(map[uint64]struct{})
	for iter.First(); iter.Valid(); iter.Next() {
		k := iter.Key()
		if len(k) < 8 {
			return nil, fmt.Errorf("audit index key too short: %d", len(k))
		}
		if exactLen != 0 && len(k) != exactLen {
			continue
		}
		seq := binary.BigEndian.Uint64(k[len(k)-8:])
		if _, ok := seen[seq]; ok {
			continue
		}
		seen[seq] = struct{}{}
		seqs = append(seqs, seq)
	}
	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("iterating audit index: %w", err)
	}

	// Keys sort by value then seq, so a range/match-any scan can surface
	// sequences out of global order (e.g. two ledgers, or a [lo,hi] range).
	// Callers rely on ascending seq order for cursor/reverse pagination and
	// for set intersection/union, so normalize here.
	slices.Sort(seqs)

	return seqs, nil
}

// AuditIndexSnapshot binds audit lookups to one readstore snapshot. Filter
// compilation and its Raft certificate must use the same instance.
type AuditIndexSnapshot struct{ reader dal.PebbleReader }

// NewAuditIndexSnapshot returns the audit lookup surface for a pinned reader.
func NewAuditIndexSnapshot(reader dal.PebbleReader) *AuditIndexSnapshot {
	return &AuditIndexSnapshot{reader: reader}
}

// AuditSeqsByString returns audit sequences indexed under a string field for an
// exact value (equality match).
//
// Matching is a prefix scan over [field][value\x00]. Because an indexed value
// may itself contain a NUL byte (a caller_subject is an arbitrary auth-server
// string), the prefix alone is ambiguous — "alice" would also match a value
// stored as "alice\x00evil". The exact-length guard (prefix + 8-byte seq)
// rejects any key longer than a single [prefix][seq] entry, so only the true
// equality matches survive.
func (s *Store) AuditSeqsByString(field byte, value string) ([]uint64, error) {
	return auditSeqsByString(s.db, field, value)
}

func (s *AuditIndexSnapshot) AuditSeqsByString(field byte, value string) ([]uint64, error) {
	return auditSeqsByString(s.reader, field, value)
}

func auditSeqsByString(reader dal.PebbleReader, field byte, value string) ([]uint64, error) {
	kb := dal.NewKeyBuilder()
	lower := kb.Reset().
		PutByte(PrefixInternal).
		PutByte(SubInternalAuditIndex).
		PutByte(field).
		PutStringNull(value).
		Build()

	return auditSeqsForPrefix(reader, lower, prefixUpperBound(lower), len(lower)+8)
}

// AuditSeqsByStringPrefix returns audit sequences whose indexed string value
// starts with value. The range stops at the successor of the raw value prefix;
// it never leaves the selected audit field and never scans the audit zone.
func (s *Store) AuditSeqsByStringPrefix(field byte, value string) ([]uint64, error) {
	return auditSeqsByStringPrefix(s.db, field, value)
}

func (s *AuditIndexSnapshot) AuditSeqsByStringPrefix(field byte, value string) ([]uint64, error) {
	return auditSeqsByStringPrefix(s.reader, field, value)
}

func auditSeqsByStringPrefix(reader dal.PebbleReader, field byte, value string) ([]uint64, error) {
	// NUL is used as the value terminator in AuditIndexStringKey. A prefix
	// operand containing NUL shares a byte-prefix with shorter exact keys and
	// would produce false-positive matches. Reject it explicitly.
	// The audit filter compiler (indexIdempotencyKeyLeaf) also guards this at
	// the gRPC layer; this check is defence-in-depth for direct callers.
	if strings.ContainsRune(value, '\x00') {
		return nil, errors.New("audit index prefix operand must not contain NUL")
	}

	kb := dal.NewKeyBuilder()
	lower := kb.Reset().
		PutByte(PrefixInternal).
		PutByte(SubInternalAuditIndex).
		PutByte(field).
		PutBytes([]byte(value)).
		Build()

	return auditSeqsForPrefix(reader, lower, prefixUpperBound(lower), 0)
}

// AuditSeqsByOutcome returns audit sequences for success (true) or failure (false).
func (s *Store) AuditSeqsByOutcome(success bool) ([]uint64, error) {
	return auditSeqsByOutcome(s.db, success)
}

func (s *AuditIndexSnapshot) AuditSeqsByOutcome(success bool) ([]uint64, error) {
	return auditSeqsByOutcome(s.reader, success)
}

func auditSeqsByOutcome(reader dal.PebbleReader, success bool) ([]uint64, error) {
	var b byte
	if success {
		b = 1
	}
	kb := dal.NewKeyBuilder()
	lower := kb.Reset().
		PutByte(PrefixInternal).
		PutByte(SubInternalAuditIndex).
		PutByte(AuditFieldOutcome).
		PutByte(b).
		Build()

	return auditSeqsForPrefix(reader, lower, prefixUpperBound(lower), 0)
}

// AuditSeqsByUint64Range returns audit sequences for a numeric field whose value
// falls in [lo, hi] inclusive.
func (s *Store) AuditSeqsByUint64Range(field byte, lo, hi uint64) ([]uint64, error) {
	return auditSeqsByUint64Range(s.db, field, lo, hi)
}

func (s *AuditIndexSnapshot) AuditSeqsByUint64Range(field byte, lo, hi uint64) ([]uint64, error) {
	return auditSeqsByUint64Range(s.reader, field, lo, hi)
}

func auditSeqsByUint64Range(reader dal.PebbleReader, field byte, lo, hi uint64) ([]uint64, error) {
	kb := dal.NewKeyBuilder()
	lower := kb.Reset().
		PutByte(PrefixInternal).
		PutByte(SubInternalAuditIndex).
		PutByte(field).
		PutUint64(lo).
		Build()

	ukb := dal.NewKeyBuilder()
	var upper []byte
	if hi == ^uint64(0) {
		fieldPrefix := ukb.Reset().
			PutByte(PrefixInternal).
			PutByte(SubInternalAuditIndex).
			PutByte(field).
			Build()
		upper = prefixUpperBound(fieldPrefix)
	} else {
		upper = ukb.Reset().
			PutByte(PrefixInternal).
			PutByte(SubInternalAuditIndex).
			PutByte(field).
			PutUint64(hi + 1).
			Build()
	}

	return auditSeqsForPrefix(reader, lower, upper, 0)
}
