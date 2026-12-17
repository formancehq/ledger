package indexbuilder

import (
	"context"
	"fmt"
	"time"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// processBackfillPostings is the fast path for backfilling posting-related
// indexes (ADDRESS, SOURCE_ADDRESS, DESTINATION_ADDRESS). It reads raw Pebble values
// and uses a protowire parser that only extracts the fields needed for posting
// indexation (~30% of the payload), skipping metadata, balances, volumes,
// timestamps, signatures and hash.
//
// This reduces allocations from ~32/op (UnmarshalVT + resetLogForReuse) to ~5/op
// and avoids parsing ~70% of each log entry's bytes.
func (b *Builder) processBackfillPostings(ctx context.Context, stop <-chan struct{}, task *backfillTask, deadline time.Time) error {
	handle, err := b.pebbleStore.NewDirectReadHandle()
	if err != nil {
		return fmt.Errorf("creating read handle for postings backfill: %w", err)
	}

	defer func() { _ = handle.Close() }()

	// Determine which posting-derived index this task drives. The shared
	// posting walk gates each output on a flag (address mappings) or on the
	// cfg (account-by-asset hook), so exactly one of the two backfill modes
	// is active per task.
	var (
		indexAny         bool
		indexSource      bool
		indexDestination bool
		// cfg controls the account-by-asset hook in indexPostingAddressMappings.
		// An empty config leaves ACCT_BUILTIN_INDEX_ASSET unregistered so the
		// hook is a no-op; only the account-asset task registers it.
		cfg = newLedgerIndexConfig()
	)

	switch k := task.index.GetKind().(type) {
	case *commonpb.IndexID_TxBuiltin:
		// A tx-address builtin task: turn on the matching address-mapping
		// flag and leave the account-by-asset hook off (cfg stays empty).
		indexAny = k.TxBuiltin == commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS
		indexSource = k.TxBuiltin == commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS
		indexDestination = k.TxBuiltin == commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS
	case *commonpb.IndexID_AccountBuiltin:
		if k.AccountBuiltin != commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET {
			// Unreachable by design: isPostingIndex only routes the account
			// has-asset builtin here. A miss means a misrouted task, which
			// would otherwise spin as a no-op forever with the index stuck
			// BUILDING — fail loud per invariant #7.
			return fmt.Errorf("invariant: processBackfillPostings reached with non-asset account builtin index %v", task.index.GetKind())
		}
		// Account has-asset task: register only the account-asset index so
		// the shared walk writes account-by-asset entries (all address-
		// mapping flags stay off).
		cfg.byCanonical[indexes.Canonical(task.index)] = &commonpb.Index{Id: task.index}
	default:
		// Unreachable by design: see above — isPostingIndex gates this
		// function to tx-address builtins and the account has-asset index.
		return fmt.Errorf("invariant: processBackfillPostings reached with non-posting index %v", task.index.GetKind())
	}

	cfg.initialBackfill = true

	var parsed parsedLog

	return b.replayBackfillAudit(ctx, handle, stop, task, deadline, func(raw []byte, coords auditpb.LogCoordinates, transient map[domain.AccountAssetKey]struct{}) error {
		if err := parsePostingsFromLog(raw, &parsed); err != nil {
			return err
		}
		if err := coords.ValidateSequence(parsed.Sequence); err != nil {
			return err
		}

		// DeleteLedger: only the ledger under construction matters. The
		// backfill replays the GLOBAL log for a single-ledger task, so a
		// historical delete for any *other* ledger must NOT be acted on.
		// For task.ledger itself, purge only this task's target generation:
		// a live-style full wipe here would destroy current-generation
		// version/cursor/tracker state and unrelated READY indexes. The
		// narrow purge still prevents a same-name recreate from retaining
		// stale account-by-asset (or address-mapping) rows. The following
		// clearAccountAssetDedupAfterLedgerDelete call invalidates the in-batch
		// dedup state so the recreate's writes — queued after the range
		// delete and ordered after it at commit — are not suppressed.
		// processCreateLedger rejects a create under a soft-deleted name,
		// so this branch is defensive.
		if parsed.DeletedLedger != "" {
			if parsed.DeletedLedger == task.ledger {
				if err := b.purgeBackfillTaskGeneration(task); err != nil {
					return err
				}

				b.clearAccountAssetDedupAfterLedgerDelete()
			}

			return nil
		}

		// This task only builds task.ledger's index, and the writes below
		// are keyed by parsed.Ledger — skip logs belonging to other ledgers.
		if parsed.Ledger != task.ledger {
			return nil
		}

		// Metadata-only logs can still carry a terminal account purge.
		if parsed.LogType == 0 && len(parsed.PurgedAccounts) == 0 {
			return nil
		}

		kb := b.kb
		excludedVolumes := newPostingExclusions(transient, &parsed)

		// Stamp the account-by-asset rows with the source log's own
		// sequence — the same value the live fold writes for this log,
		// so a backfilled row and a live-written row are identical and
		// pinned reads resolve them the same way on every replica.
		b.wb.SetEventSequence(coords.Sequence)

		for i := range parsed.Postings {
			p := &parsed.Postings[i]
			if err := b.indexPostingAddressMappings(
				kb, cfg, parsed.Ledger, parsed.TxID, p.Source, p.Destination, p.Asset, p.Color,
				indexAny, indexSource, indexDestination, excludedVolumes,
			); err != nil {
				return err
			}
		}
		if err := b.indexPurgedAccounts(cfg, parsed.Ledger, parsed.PurgedAccounts); err != nil {
			return err
		}

		return nil
	})
}

// isPostingIndex returns true if the index is replayed through the shared
// posting walk during backfill: the transaction builtin address indexes
// (ADDRESS, SOURCE_ADDRESS, DESTINATION_ADDRESS) and the account has-asset index.
func isPostingIndex(id *commonpb.IndexID) bool {
	switch k := id.GetKind().(type) {
	case *commonpb.IndexID_TxBuiltin:
		switch k.TxBuiltin {
		case commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS,
			commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS,
			commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS:
			return true
		}
	case *commonpb.IndexID_AccountBuiltin:
		return k.AccountBuiltin == commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET
	}

	return false
}
