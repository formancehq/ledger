package indexbuilder

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/proposalpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type appliedProposalSync struct {
	// Current loaded entry (nil when exhausted or not yet loaded).
	current *proposalpb.AppliedProposal

	// Log sequence range covered by the current entry.
	minLogSeq uint64
	maxLogSeq uint64

	// Sequence of the current entry (for progress persistence).
	currentSeq uint64
	// Last sequence known to be entirely before the next log we care about.
	resumeAfterSeq uint64

	cursor    cursor.Cursor[*proposalpb.AppliedProposal]
	exhausted bool
	iterErr   error
}

// newAppliedProposalSync creates an appliedProposalSync that reads entries
// from the given Pebble handle, starting after afterSeq.
func newAppliedProposalSync(ctx context.Context, handle dal.PebbleReader, afterSeq uint64) (*appliedProposalSync, error) {
	var filter *uint64
	if afterSeq > 0 {
		filter = &afterSeq
	}

	cursor, err := query.ReadAppliedProposals(ctx, handle, filter)
	if err != nil {
		return nil, err
	}

	s := &appliedProposalSync{cursor: cursor, resumeAfterSeq: afterSeq}
	// Pre-load the first usable entry.
	s.advance()

	return s, nil
}

// advance moves to the next AppliedProposal entry, skipping entries that did
// not produce any log (they cover no log sequence range). Non-EOF cursor
// errors (corrupt proto, Pebble failure) are stashed on iterErr and the
// sync is marked exhausted so a downstream silent-empty-set does not paper
// over the failure — the caller MUST check err() after each batch.
func (s *appliedProposalSync) advance() {
	for {
		entry, err := s.cursor.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				s.exhausted = true
				s.current = nil

				return
			}

			s.iterErr = fmt.Errorf("reading applied proposal: %w", err)
			s.exhausted = true
			s.current = nil

			return
		}

		if entry.GetMaxLogSequence() == 0 {
			// All-idempotent proposal: nothing for the index builder to
			// process. Skip but keep the resume sequence up to date.
			s.currentSeq = entry.GetSequence()
			s.resumeAfterSeq = entry.GetSequence()

			continue
		}

		s.current = entry
		s.currentSeq = entry.GetSequence()
		s.minLogSeq = entry.GetMinLogSequence()
		s.maxLogSeq = entry.GetMaxLogSequence()

		return
	}
}

func (s *appliedProposalSync) coverLog(logSeq uint64) {
	if s.iterErr != nil {
		return
	}

	if s.exhausted {
		s.iterErr = fmt.Errorf(
			"applied proposal stream exhausted before reaching log %d: "+
				"every successful proposal must emit an AppliedProposal entry covering its created logs",
			logSeq,
		)

		return
	}

	s.advanceBefore(logSeq)

	if s.current == nil {
		s.iterErr = fmt.Errorf(
			"applied proposal stream exhausted before reaching log %d: "+
				"every successful proposal must emit an AppliedProposal entry covering its created logs",
			logSeq,
		)

		return
	}

	if logSeq < s.minLogSeq {
		s.iterErr = fmt.Errorf(
			"log %d falls in a gap before applied proposal range [%d, %d]: "+
				"a created log must lie inside its proposal's coverage",
			logSeq, s.minLogSeq, s.maxLogSeq,
		)

		return
	}

	// logSeq > s.maxLogSeq is structurally unreachable here: advanceBefore
	// only stops when logSeq <= s.maxLogSeq or s.current becomes nil (the
	// branch above).
}

// advanceBefore advances past entries whose log range is entirely before
// logSeq. The resulting resume sequence is safe for a future
// newAppliedProposalSync call: it never skips an entry that could still
// cover logSeq.
func (s *appliedProposalSync) advanceBefore(logSeq uint64) {
	for s.current != nil && logSeq > s.maxLogSeq {
		s.resumeAfterSeq = s.currentSeq
		s.advance()
	}
}

func (s *appliedProposalSync) resumeSequence() uint64 {
	return s.resumeAfterSeq
}

func (s *appliedProposalSync) err() error {
	return s.iterErr
}

// close releases the underlying Pebble iterator.
func (s *appliedProposalSync) close() error {
	if s.cursor != nil {
		return s.cursor.Close()
	}

	return nil
}
