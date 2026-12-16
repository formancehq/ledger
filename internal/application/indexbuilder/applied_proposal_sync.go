package indexbuilder

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/proposalpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// appliedProposalSync maintains a Pebble iterator over the AppliedProposal
// stream and exposes the transient-volume exclusion set for the current
// proposal. Purged volumes are NOT served from here — they live on each
// Log.purged_volumes and are read inline by process_logs.
//
// The sync algorithm is a merge of two sorted streams:
//   - The log iterator advances sequentially (handled by processLogs).
//   - The AppliedProposal iterator runs ahead; for each entry it caches the
//     log_sequence range and the transient_volumes map.
//
// When processLogs encounters a log whose sequence falls within the current
// AppliedProposal's range, the transient set is available. When the log
// sequence exceeds the range, the iterator advances to the next entry.
// Failed proposals leave gaps in the sequence space (no AppliedProposal
// emitted); the iterator transparently skips over them.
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

	// Cached transient (account, asset) set keyed by ledger to avoid
	// rebuilding for every log in the same proposal.
	cachedLedger    string
	cachedTransient map[domain.AccountAssetKey]struct{}

	cursor    cursor.Cursor[*proposalpb.AppliedProposal]
	exhausted bool
	// iterErr captures the first non-EOF error advance() saw on the
	// cursor (corrupt proto, Pebble iterator failure, etc.). The caller
	// MUST check err() after every batch — a silently-empty transient set
	// would otherwise let the indexer write account->tx mappings for
	// volumes that should have been skipped, producing a wrong index
	// the operator has no signal about.
	iterErr error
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

			// Non-EOF: real iterator/unmarshal failure. Mark the sync
			// exhausted so subsequent transientForLedger calls return
			// nil instead of the last-cached (potentially stale) entry,
			// and surface the error to the caller via err().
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
		s.cachedLedger = ""
		s.cachedTransient = nil

		return
	}
}

// transientForLedger advances the iterator until the current entry covers
// logSeq, then returns the transient (account, asset) exclusion set for the
// given ledger (nil when there are none). Purged volumes must be merged in
// by the caller from Log.purged_volumes.
//
// Coverage invariant: every successful proposal writes an AppliedProposal
// entry covering its created logs, atomically in the same Pebble batch.
// Failed and all-idempotent proposals produce no logs (failed) or no
// proposal entry (all-idempotent — skipped by advance), so a logSeq we
// are asked about must always fall inside the current proposal's range.
// A mismatch is a should-not-happen and is stashed on iterErr (per
// CLAUDE.md invariant #7); the caller's err() check will surface it
// instead of letting the indexer persist mappings without the proper
// transient exclusions.
func (s *appliedProposalSync) transientForLedger(logSeq uint64, ledger string) map[domain.AccountAssetKey]struct{} {
	if s.iterErr != nil {
		return nil
	}

	if s.exhausted {
		s.iterErr = fmt.Errorf(
			"applied proposal stream exhausted before reaching log %d: "+
				"every successful proposal must emit an AppliedProposal entry covering its created logs",
			logSeq,
		)

		return nil
	}

	s.advanceBefore(logSeq)

	if s.current == nil {
		s.iterErr = fmt.Errorf(
			"applied proposal stream exhausted before reaching log %d: "+
				"every successful proposal must emit an AppliedProposal entry covering its created logs",
			logSeq,
		)

		return nil
	}

	if logSeq < s.minLogSeq {
		s.iterErr = fmt.Errorf(
			"log %d falls in a gap before applied proposal range [%d, %d]: "+
				"a created log must lie inside its proposal's coverage",
			logSeq, s.minLogSeq, s.maxLogSeq,
		)

		return nil
	}

	// logSeq > s.maxLogSeq is structurally unreachable here: advanceBefore
	// only stops when logSeq <= s.maxLogSeq or s.current becomes nil (the
	// branch above).

	if s.cachedLedger == ledger {
		return s.cachedTransient
	}

	s.cachedLedger = ledger
	s.cachedTransient = s.buildTransientSet(ledger)

	return s.cachedTransient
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

// buildTransientSet returns the set of transient (account, asset) volumes
// declared by the current entry for the given ledger.
func (s *appliedProposalSync) buildTransientSet(ledger string) map[domain.AccountAssetKey]struct{} {
	if s.current == nil {
		return nil
	}

	volumeList, ok := s.current.GetTransientVolumes()[ledger]
	if !ok {
		return nil
	}

	return domain.TouchedVolumeSet(volumeList.GetVolumes())
}

func (s *appliedProposalSync) resumeSequence() uint64 {
	return s.resumeAfterSeq
}

// err returns the first non-EOF cursor error advance() observed, or nil
// if the sync only ever hit clean EOFs. Callers MUST check this between
// batches: a stashed error means the transient set the sync served may be
// incomplete, which would let the indexer persist mappings for volumes
// that should have been skipped.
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

// extractPurgedVolumes returns the set of (account, asset, color) volumes
// evicted from Pebble at commit by THIS log — the UNION of draining
// (PurgedVolumes) and pure ephemeral (EphemeralVolumes). The color dimension is
// carried so the key matches the (account, asset, color) tuple isExcluded looks
// up from each posting — dropping it would leave stale index rows for colored
// evictions and wrongly exclude uncolored postings sharing the (account, asset).
// Both categories end the cell's has-asset membership. Historical
// account-to-transaction mappings must survive either kind of eviction.
//
// Empty when the order that produced the log evicted nothing.
func extractPurgedVolumes(ledgerLog ledgerLogWithPurgedVolumes) map[domain.AccountAssetKey]struct{} {
	purged := ledgerLog.GetPurgedVolumes()
	ephemeral := ledgerLog.GetEphemeralVolumes()

	if len(purged) == 0 && len(ephemeral) == 0 {
		return nil
	}

	out := make(map[domain.AccountAssetKey]struct{}, len(purged)+len(ephemeral))
	for _, v := range purged {
		out[domain.AccountAssetKey{Account: v.GetAccount(), Asset: v.GetAsset(), Color: v.GetColor()}] = struct{}{}
	}
	for _, v := range ephemeral {
		out[domain.AccountAssetKey{Account: v.GetAccount(), Asset: v.GetAsset(), Color: v.GetColor()}] = struct{}{}
	}

	return out
}

// ledgerLogWithPurgedVolumes narrows what we need from commonpb.LedgerLog so
// tests can pass either a real proto or a fake. Covers the two on-log
// eviction lists (PurgedVolumes = draining, EphemeralVolumes = pure
// ephemeral). See LedgerLog proto docs for the disjoint-set invariant.
type ledgerLogWithPurgedVolumes interface {
	GetPurgedVolumes() []*commonpb.TouchedVolume
	GetEphemeralVolumes() []*commonpb.TouchedVolume
	GetPurgedAccounts() []string
}

// postingExclusions classifies the cells a log's postings touch. Both sets are
// keyed by the full account/asset/color cell; they are disjoint because the FSM
// assigns each cell one end-of-proposal outcome. A nil pointer means no cell is
// transient or evicted.
type postingExclusions struct {
	// transient cells are never written: they produce neither has-asset events
	// nor transaction address mappings.
	transient map[domain.AccountAssetKey]struct{}
	// evicted cells were purged when the proposal committed: has-asset records
	// them as no longer held, while address mappings keep their history.
	evicted        map[domain.AccountAssetKey]struct{}
	purgedAccounts map[string]struct{}
}

func (e *postingExclusions) isPurgedAccount(account string) bool {
	if e == nil {
		return false
	}
	_, ok := e.purgedAccounts[account]

	return ok
}

// excludedForLog is shared by live folding, generic replay and fast postings
// backfill. The FSM stamps an eviction on every log of the proposal that
// touched the cell, so a cell funded and drained within one proposal is never
// recorded as held, as when the drain comes in a later proposal.
func (s *appliedProposalSync) excludedForLog(logSeq uint64, ledger string, log ledgerLogWithPurgedVolumes) *postingExclusions {
	var transient map[domain.AccountAssetKey]struct{}
	if s != nil {
		transient = s.transientForLedger(logSeq, ledger)
	}

	return newPostingExclusions(transient, log)
}

func newPostingExclusions(transient map[domain.AccountAssetKey]struct{}, log ledgerLogWithPurgedVolumes) *postingExclusions {
	purgedAccounts := make(map[string]struct{}, len(log.GetPurgedAccounts()))
	for _, account := range log.GetPurgedAccounts() {
		purgedAccounts[account] = struct{}{}
	}

	return &postingExclusions{
		transient:      transient,
		evicted:        extractPurgedVolumes(log),
		purgedAccounts: purgedAccounts,
	}
}
