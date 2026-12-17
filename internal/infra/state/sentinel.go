package state

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"maps"
	"math/big"
	"slices"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/cockroachdb/pebble/v2"
	"github.com/holiman/uint256"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ErrVolumeCachePebbleDivergence is returned when the cache volume does not
// match what was persisted to Pebble, indicating a cache/storage inconsistency.
//
// Like every sentinel failure and diagnostic it names the full
// (ledger, account, asset, color) identity: color is part of what makes a
// volume key unique, so leaving it out merges two distinct offenders into one
// indistinguishable message.
type ErrVolumeCachePebbleDivergence struct {
	Key          domain.VolumeKey
	CacheInput   string
	CacheOutput  string
	PebbleInput  string
	PebbleOutput string
	RaftIndex    uint64
}

func (e *ErrVolumeCachePebbleDivergence) Error() string {
	return fmt.Sprintf(
		"cache/pebble volume divergence for %q/%s/%s/%s at raft index %d: cache(input=%s, output=%s) != pebble(input=%s, output=%s)",
		e.Key.LedgerName, e.Key.Account, e.Key.Asset, e.Key.Color, e.RaftIndex,
		e.CacheInput, e.CacheOutput, e.PebbleInput, e.PebbleOutput,
	)
}

// deduplicateVolumeUpdates collects volume updates from all ApplyResults and
// keeps only the latest update per canonical key. When multiple raft entries in
// the same ApplyEntries batch modify the same volume, only the last entry's
// value is persisted in Pebble (earlier entries are deleted by mergeSimple's
// DeleteAt). Results are iterated in order so later entries naturally overwrite
// earlier ones.
//
// Volumes purged by ephemeral purge in a later entry are excluded: the purge
// deletes the Pebble entry written by the earlier entry, so verifying the
// earlier entry's expected value would fail with "volume missing from pebble".
// Account closure removes expectations from earlier results, including untouched
// cells. Each result supplies only its final surviving cells; funding after a
// closure in that same result belongs to a fresh lifetime and remains checked.
// Ledger deletion likewise removes all volume writes at or before its result,
// including writes in the same proposal: Merge stages its deletion cascade last.
// The result index matters: same-name recreation is rejected, so a later write
// for a deleted ledger is an error that post-commit checks must still detect.
func deduplicateVolumeUpdates(results []ApplyResult) []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
	lastDeletion := make(map[string]int)
	lastClosure := make(map[domain.AccountKey]int)
	for i, r := range results {
		for _, account := range r.closedAccounts {
			lastClosure[account.AccountKey] = i
		}
		for _, ledger := range r.deletedLedgerNames {
			lastDeletion[ledger] = i
		}
	}

	seen := make(map[domain.VolumeKey]int) // key -> index in deduped slice
	var deduped []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]

	for i, r := range results {
		for _, update := range r.volumeUpdates {
			if closedAt, ok := lastClosure[update.Key.AccountKey]; ok && i < closedAt {
				continue // These cells belong to a lifetime closed by a later result.
			}
			if deletedAt, ok := lastDeletion[update.Key.LedgerName]; ok && i <= deletedAt {
				continue // This expected write is intentionally removed by the cascade.
			}
			if idx, ok := seen[update.Key]; ok {
				deduped[idx] = update
			} else {
				seen[update.Key] = len(deduped)
				deduped = append(deduped, update)
			}
		}

		// Remove volumes that were purged by this entry's ephemeral purge.
		// A purge deletes the Pebble entry, which may have been written by
		// an earlier entry in this same batch.
		for _, key := range r.purgedVolumeKeys {
			if idx, ok := seen[key]; ok {
				// Mark as removed by setting to zero value; compact below.
				deduped[idx] = attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{}
				delete(seen, key)
			}
		}
	}

	// Compact: remove zero-value entries left by purge removals.
	compact := deduped[:0]
	for _, u := range deduped {
		if len(u.CanonicalKey) > 0 {
			compact = append(compact, u)
		}
	}

	return compact
}

// verifyPostCommitVolumes reads back volumes from Pebble after batch commit
// and compares them with the expected values from the Merge (update.New).
// This catches bugs where Pebble diverges from what the FSM intended to write.
//
// We use update.New (the value written during Merge) instead of reading from
// the cache because cache generation rotations during a batch can evict entries
// before this verification runs (e.g., during replay of large batches spanning
// multiple generation thresholds).
//
// After the fix/checkpoint-commit-race refactor, all main-store writes go
// through a single runCommitter goroutine, and the sentinel reads from a
// Pebble snapshot pinned to the post-commit moment of THIS batch. Any
// divergence reported here must therefore be a genuine FSM determinism bug
// (cache value vs. serialized batch value computed differently for the same
// key) — NOT a race between two concurrent commit paths. The earlier
// "racing checkpoint commit" failure mode (issue #424 / EN-1235) is no
// longer possible.
func verifyPostCommitVolumes(
	store dal.PebbleGetter,
	volumeAttr *attributes.Attribute[*raftcmdpb.VolumePair],
	volumeUpdates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair],
	raftIndex uint64,
	logger logging.Logger,
) error {
	for _, update := range volumeUpdates {
		// Read from Pebble (the committed value)
		pebbleValue, err := volumeAttr.Get(store, update.CanonicalKey)
		if err != nil {
			return fmt.Errorf("reading volume from pebble for verification: %w", err)
		}

		if pebbleValue == nil {
			assert.Unreachable("committed volume is present in pebble", map[string]any{
				"ledger":         update.Key.LedgerName,
				"account":        update.Key.Account,
				"asset":          update.Key.Asset,
				"color":          update.Key.Color,
				"raftIndex":      raftIndex,
				"expectedInput":  update.New.GetInput().ToBigInt().String(),
				"expectedOutput": update.New.GetOutput().ToBigInt().String(),
			})
			logger.WithFields(map[string]any{
				"ledger":       update.Key.LedgerName,
				"account":      update.Key.Account,
				"asset":        update.Key.Asset,
				"color":        update.Key.Color,
				"raftIndex":    raftIndex,
				"canonicalKey": hex.EncodeToString(update.CanonicalKey),
				"id":           fmt.Sprintf("%x", update.ID),
			}).Errorf("SENTINEL DIAG: volume missing from pebble after commit")

			return fmt.Errorf("volume missing from pebble after commit for %q/%s/%s/%s at raft index %d (canonicalKey=%x)",
				update.Key.LedgerName, update.Key.Account, update.Key.Asset, update.Key.Color,
				raftIndex, update.CanonicalKey)
		}

		// Compare Pebble value with the expected value from Merge
		pebbleInput := pebbleValue.GetInput().ToBigInt()
		pebbleOutput := pebbleValue.GetOutput().ToBigInt()
		expectedInput := update.New.GetInput().ToBigInt()
		expectedOutput := update.New.GetOutput().ToBigInt()

		if pebbleInput.Cmp(expectedInput) != 0 || pebbleOutput.Cmp(expectedOutput) != 0 {
			// Log full diagnostic before asserting.
			//
			// Genuine FSM bug — not a race. Single committer + snapshot read
			// rule out the previous mid-batch-commit cause (see #424 / EN-1235).
			// Look at the SENTINEL TRACE entries dumped right after for the
			// proposal that produced this update, and at deduplicateVolumeUpdates
			// for cross-entry interactions.
			logger.WithFields(map[string]any{
				"ledger":         update.Key.LedgerName,
				"account":        update.Key.Account,
				"asset":          update.Key.Asset,
				"color":          update.Key.Color,
				"expectedInput":  expectedInput.String(),
				"expectedOutput": expectedOutput.String(),
				"pebbleInput":    pebbleInput.String(),
				"pebbleOutput":   pebbleOutput.String(),
				"raftIndex":      raftIndex,
				"canonicalKey":   hex.EncodeToString(update.CanonicalKey),
				"id":             fmt.Sprintf("%x", update.ID),
			}).Errorf("SENTINEL DIAG: cache/pebble volume divergence (FSM determinism bug)")

			assert.Unreachable("cache pebble volume divergence", map[string]any{
				"ledger":         update.Key.LedgerName,
				"account":        update.Key.Account,
				"asset":          update.Key.Asset,
				"color":          update.Key.Color,
				"expectedInput":  expectedInput.String(),
				"expectedOutput": expectedOutput.String(),
				"pebbleInput":    pebbleInput.String(),
				"pebbleOutput":   pebbleOutput.String(),
				"raftIndex":      raftIndex,
			})

			return &ErrVolumeCachePebbleDivergence{
				Key:          update.Key,
				CacheInput:   expectedInput.String(),
				CacheOutput:  expectedOutput.String(),
				PebbleInput:  pebbleInput.String(),
				PebbleOutput: pebbleOutput.String(),
				RaftIndex:    raftIndex,
			}
		}
	}

	return nil
}

// verifyVolumeUpdateMonotonicity checks that volume updates are monotonically
// increasing (input and output can only grow, never shrink). A shrinking volume
// indicates a stale base value was used during processing.
//
// Post-EN-1378, an undefined Old (or nil Old.Value()) is a legitimate state:
// admission emits a Declare for absent volume keys, the FSM-side cache stays
// empty, and the first PutVolume on a fresh (account, asset) records the
// non-zero new value without any prior cache entry to surface as Old. The
// implicit baseline is VolumePair{0,0}; monotonicity from zero is trivially
// satisfied for any non-negative Uint256, so the check short-circuits.
func verifyVolumeUpdateMonotonicity(
	volumeUpdates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair],
) error {
	for _, update := range volumeUpdates {
		if !update.Old.IsDefined() || update.Old.Value() == nil {
			continue
		}

		old := update.Old.Value()

		oldInput := old.GetInput().ToBigInt()
		oldOutput := old.GetOutput().ToBigInt()
		newInput := update.New.GetInput().ToBigInt()
		newOutput := update.New.GetOutput().ToBigInt()

		if newInput.Cmp(oldInput) < 0 {
			assert.Unreachable("volume input decreased", map[string]any{
				"ledger":   update.Key.LedgerName,
				"account":  update.Key.Account,
				"asset":    update.Key.Asset,
				"color":    update.Key.Color,
				"oldInput": oldInput.String(),
				"newInput": newInput.String(),
			})

			return fmt.Errorf(
				"volume input decreased for %q/%s/%s/%s: old=%s, new=%s (stale base value suspected)",
				update.Key.LedgerName, update.Key.Account, update.Key.Asset, update.Key.Color,
				oldInput.String(), newInput.String(),
			)
		}

		if newOutput.Cmp(oldOutput) < 0 {
			assert.Unreachable("volume output decreased", map[string]any{
				"ledger":    update.Key.LedgerName,
				"account":   update.Key.Account,
				"asset":     update.Key.Asset,
				"color":     update.Key.Color,
				"oldOutput": oldOutput.String(),
				"newOutput": newOutput.String(),
			})

			return fmt.Errorf(
				"volume output decreased for %q/%s/%s/%s: old=%s, new=%s (stale base value suspected)",
				update.Key.LedgerName, update.Key.Account, update.Key.Asset, update.Key.Color,
				oldOutput.String(), newOutput.String(),
			)
		}
	}

	return nil
}

// verifyVolumeDeltasMatchPostings cross-checks that the volume deltas produced
// by buffer processing match what the postings in the committed logs prescribe.
// This catches bugs where volumes are updated incorrectly (wrong amount, wrong
// account, or missed posting), including balanced writes not explained by any
// posting. Call with pre-purge logical updates: cache resets and persisted
// deletions are lifecycle effects, not posting deltas.
func verifyVolumeDeltasMatchPostings(
	volumeUpdates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair],
	logs []*commonpb.Log,
) error {
	actual := make(map[domain.VolumeKey]*volumeDelta)
	accumulateVolumeDeltas(actual, volumeUpdates)

	return verifyVolumeDeltasAgainstPostings(actual, logs)
}

// volumeDelta uses arbitrary precision: repeated lifetimes at the same address
// may together exceed a single persisted uint256 counter.
type volumeDelta struct {
	input, output *big.Int
}

func accumulateVolumeDeltas(actual map[domain.VolumeKey]*volumeDelta, volumeUpdates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) {
	for _, update := range volumeUpdates {
		newInput := update.New.GetInput().ToBigInt()
		newOutput := update.New.GetOutput().ToBigInt()

		// Post-EN-1378: an undefined Old is a legitimate "first write on a
		// fresh (account, asset)" — admission's Declare leaves the cache
		// empty, so the FSM's first PutVolume has no prior entry to record
		// as Old. Baseline is VolumePair{0,0}; the delta reduces to the
		// new values themselves.
		oldInput := big.NewInt(0)
		oldOutput := big.NewInt(0)

		if update.Old.IsDefined() && update.Old.Value() != nil {
			oldInput = update.Old.Value().GetInput().ToBigInt()
			oldOutput = update.Old.Value().GetOutput().ToBigInt()
		}

		inputDelta := new(big.Int).Sub(newInput, oldInput)
		outputDelta := new(big.Int).Sub(newOutput, oldOutput)

		if accumulated := actual[update.Key]; accumulated != nil {
			accumulated.input.Add(accumulated.input, inputDelta)
			accumulated.output.Add(accumulated.output, outputDelta)
		} else {
			actual[update.Key] = &volumeDelta{input: inputDelta, output: outputDelta}
		}
	}
}

func verifyVolumeDeltasAgainstPostings(actual map[domain.VolumeKey]*volumeDelta, logs []*commonpb.Log) error {
	expected := make(map[domain.VolumeKey]*volumeDelta)

	for _, log := range logs {
		if log.GetPayload() == nil {
			continue
		}

		apply, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply)
		if !ok || apply.Apply == nil || apply.Apply.GetLog() == nil || apply.Apply.GetLog().GetData() == nil {
			continue
		}

		ledgerName := apply.Apply.GetLedgerName()
		data := apply.Apply.GetLog().GetData()

		var postings []*commonpb.Posting

		switch p := data.GetPayload().(type) {
		case *commonpb.LedgerLogPayload_CreatedTransaction:
			if p.CreatedTransaction != nil && p.CreatedTransaction.GetTransaction() != nil {
				postings = p.CreatedTransaction.GetTransaction().GetPostings()
			}
		case *commonpb.LedgerLogPayload_RevertedTransaction:
			if p.RevertedTransaction != nil && p.RevertedTransaction.GetRevertTransaction() != nil {
				postings = p.RevertedTransaction.GetRevertTransaction().GetPostings()
			}
		}

		for _, posting := range postings {
			amount := posting.GetAmount().ToBigInt()

			srcKey := domain.NewVolumeKey(ledgerName, posting.GetSource(), posting.GetAsset(), posting.GetColor())
			dstKey := domain.NewVolumeKey(ledgerName, posting.GetDestination(), posting.GetAsset(), posting.GetColor())

			if _, ok := expected[srcKey]; !ok {
				expected[srcKey] = &volumeDelta{input: big.NewInt(0), output: big.NewInt(0)}
			}

			expected[srcKey].output.Add(expected[srcKey].output, amount)

			if _, ok := expected[dstKey]; !ok {
				expected[dstKey] = &volumeDelta{input: big.NewInt(0), output: big.NewInt(0)}
			}

			expected[dstKey].input.Add(expected[dstKey].input, amount)
		}
	}

	// Both scans range a map, so they collect every offender and report the
	// lowest-sorting one rather than whichever the iteration reached first:
	// the same divergent input must produce the same assertion details and the
	// same error string on every replica and every replay, or cross-timeline
	// triage cannot correlate them. Nothing is appended on the happy path.
	// Every message below names the full (ledger, account, asset, color)
	// identity that ordering sorts on, or the representative it names would be
	// indistinguishable from offenders that differ only by color.
	var missing, mismatched []domain.VolumeKey

	for key, exp := range expected {
		act, ok := actual[key]
		if !ok {
			missing = append(missing, key)

			continue
		}

		if exp.input.Cmp(act.input) != 0 || exp.output.Cmp(act.output) != 0 {
			mismatched = append(mismatched, key)
		}
	}

	if key, ok := lowestVolumeKey(missing); ok {
		exp := expected[key]

		return reportVolumeOffense("posting has a volume update", key, len(missing),
			map[string]any{
				"expectedInput": exp.input.String(), "expectedOutput": exp.output.String(),
			},
			"volume delta missing",
			fmt.Sprintf("expected input_delta=%s output_delta=%s", exp.input, exp.output),
		)
	}

	if key, ok := lowestVolumeKey(mismatched); ok {
		exp, act := expected[key], actual[key]

		return reportVolumeOffense("volume delta matches posting quantities", key, len(mismatched),
			map[string]any{
				"expectedInput": exp.input.String(), "expectedOutput": exp.output.String(),
				"actualInput": act.input.String(), "actualOutput": act.output.String(),
			},
			"volume delta mismatch",
			fmt.Sprintf("expected(input_delta=%s, output_delta=%s), actual(input_delta=%s, output_delta=%s)",
				exp.input, exp.output, act.input, act.output),
		)
	}

	// A conserved but unrelated debit/credit pair must not escape the check.
	// An unchanged touched key has no business delta and is legitimate.
	var unexplained []domain.VolumeKey

	for key, act := range actual {
		if _, ok := expected[key]; ok || (act.input.Sign() == 0 && act.output.Sign() == 0) {
			continue
		}

		unexplained = append(unexplained, key)
	}

	if key, ok := lowestVolumeKey(unexplained); ok {
		act := actual[key]

		return reportVolumeOffense("nonzero volume delta is explained by postings", key, len(unexplained),
			map[string]any{
				"actualInput": act.input.String(), "actualOutput": act.output.String(),
			},
			"unexpected volume delta",
			fmt.Sprintf("input_delta=%s output_delta=%s", act.input, act.output),
		)
	}

	return nil
}

// reportVolumeOffense names one representative offender to both sinks the
// delta checks report through: the Antithesis property and the returned error.
//
// The identity lives here rather than at each call site because it drifted
// when it did not: `volume delta missing` and `volume delta mismatch` printed
// three fields while the assertion beside them printed four, so there was no
// way to tell which offender `lowestVolumeKey` had chosen among any that
// differed only by color.
// A fourth check gets the identity, the offender count and the ordering for
// free; what it supplies is the property, the summary and its own quantities.
func reportVolumeOffense(
	property string,
	key domain.VolumeKey,
	offenders int,
	facts map[string]any,
	summary string,
	quantities string,
) error {
	details := map[string]any{
		"ledger": key.LedgerName, "account": key.Account,
		"asset": key.Asset, "color": key.Color,
		"offenders": offenders,
	}

	maps.Copy(details, facts)

	assert.Unreachable(property, details)

	return fmt.Errorf(
		"%s for %q/%s/%s/%s: %s (%d offending keys)",
		summary, key.LedgerName, key.Account, key.Asset, key.Color, quantities, offenders,
	)
}

// lowestVolumeKey names one deterministic representative from a set of
// offenders discovered through map iteration, using the same
// (Account, Asset, Color, LedgerName) total order write_set.go picks its
// storage-fault winner with — one ordering convention for volume keys.
func lowestVolumeKey(keys []domain.VolumeKey) (domain.VolumeKey, bool) {
	if len(keys) == 0 {
		return domain.VolumeKey{}, false
	}

	return slices.MinFunc(keys, compareVolumeKeys), true
}

// collectLedgerNames extracts the unique ledger names touched by the given
// proposal orders. Only Apply/CreateLedger orders (the ones that touch
// volumes) need to be aggregated for the post-commit balance invariant.
func collectLedgerNames(orders []*raftcmdpb.Order) []string {
	seen := make(map[string]struct{})

	for _, order := range orders {
		ls := order.GetLedgerScoped()
		if ls == nil {
			continue
		}

		switch ls.GetPayload().(type) {
		case *raftcmdpb.LedgerScopedOrder_Apply,
			*raftcmdpb.LedgerScopedOrder_CreateLedger:
			if name := ls.GetLedger(); name != "" {
				seen[name] = struct{}{}
			}
		}
	}

	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}

	return names
}

// collectSentinelLedgerNames extracts every ledger to check after commit and
// identifies successful deletion cascades, including deletion-only batches.
func collectSentinelLedgerNames(results []ApplyResult) ([]string, map[string]struct{}) {
	seen := make(map[string]struct{})
	deleted := make(map[string]struct{})

	for _, r := range results {
		for _, name := range r.ledgerNames {
			seen[name] = struct{}{}
		}
		for _, name := range r.deletedLedgerNames {
			seen[name] = struct{}{}
			deleted[name] = struct{}{}
		}
	}

	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}

	return names, deleted
}

// sentinelVolumeKey identifies one conserved quantity. Every posting credits
// and debits the same (asset, color), so input and output must match per key.
type sentinelVolumeKey struct {
	asset string
	color string
}

type sentinelVolumeSum struct {
	input  *big.Int
	output *big.Int
}

// sumLedgerVolumes walks a ledger's volume rows and sums input and output per
// (asset, color) in arbitrary precision. The FSM bounds each account volume
// to uint256, but a ledger-wide total may exceed it. It also returns the row
// count so a deleted ledger can be checked for leftover rows.
func sumLedgerVolumes(
	store dal.PebbleReader,
	volumeAttr *attributes.Attribute[*raftcmdpb.VolumePair],
	ledgerName string,
) (map[sentinelVolumeKey]*sentinelVolumeSum, int, error) {
	ledgerPrefix := make([]byte, dal.LedgerNameFixedSize)
	copy(ledgerPrefix, ledgerName)

	iter, err := volumeAttr.NewStreamingIter(store, ledgerPrefix)
	if err != nil {
		return nil, 0, fmt.Errorf("creating volume iterator: %w", err)
	}

	sums := make(map[sentinelVolumeKey]*sentinelVolumeSum)
	rows := 0

	for iter.Next() {
		entry := iter.Entry()

		var vk domain.VolumeKey
		if err := vk.Unmarshal(entry.CanonicalKey); err != nil {
			_ = iter.Close()

			return nil, 0, fmt.Errorf("unmarshaling volume key %s: %w", hex.EncodeToString(entry.CanonicalKey), err)
		}

		key := sentinelVolumeKey{asset: vk.Asset, color: vk.Color}

		sum, ok := sums[key]
		if !ok {
			sum = &sentinelVolumeSum{input: new(big.Int), output: new(big.Int)}
			sums[key] = sum
		}

		sum.input.Add(sum.input, entry.Value.GetInput().ToBigInt())
		sum.output.Add(sum.output, entry.Value.GetOutput().ToBigInt())
		rows++
	}

	if err := iter.Close(); err != nil {
		return nil, 0, fmt.Errorf("closing volume iterator: %w", err)
	}

	if err := iter.Err(); err != nil {
		return nil, 0, fmt.Errorf("scanning volumes: %w", err)
	}

	return sums, rows, nil
}

// verifyAggregatedVolumesBalanced checks that touched surviving ledgers balance
// per (asset, color) and deleted ledgers have no remaining volume rows. The
// latter catches a partial deletion cascade even when the leftover rows are
// balanced.
func verifyAggregatedVolumesBalanced(
	store dal.PebbleReader,
	volumeAttr *attributes.Attribute[*raftcmdpb.VolumePair],
	ledgerNames []string,
	deletedLedgerNames map[string]struct{},
	raftIndex uint64,
	logger logging.Logger,
) error {
	for _, ledgerName := range ledgerNames {
		sums, rows, err := sumLedgerVolumes(store, volumeAttr, ledgerName)
		if err != nil {
			return fmt.Errorf("aggregating volumes for ledger %q at raft index %d: %w", ledgerName, raftIndex, err)
		}
		if _, deleted := deletedLedgerNames[ledgerName]; deleted && rows > 0 {
			assert.Unreachable("deleted ledger has no volumes after commit", map[string]any{
				"ledger":            ledgerName,
				"raftIndex":         raftIndex,
				"remainingRowCount": rows,
			})

			return fmt.Errorf("deleted ledger %q still has volumes after commit at raft index %d", ledgerName, raftIndex)
		}

		// Sorted so the reported offender is deterministic across runs.
		keys := slices.SortedFunc(maps.Keys(sums), func(a, b sentinelVolumeKey) int {
			if c := cmp.Compare(a.asset, b.asset); c != 0 {
				return c
			}

			return cmp.Compare(a.color, b.color)
		})

		for _, key := range keys {
			sum := sums[key]

			if sum.input.Cmp(sum.output) != 0 {
				// Dump per-account volumes for the imbalanced asset to help
				// identify which account(s) are responsible.
				dumpPerAccountVolumes(store, volumeAttr, ledgerName, key.asset, raftIndex, logger)

				assert.Unreachable("aggregated volume imbalance", map[string]any{
					"ledger":    ledgerName,
					"asset":     key.asset,
					"color":     key.color,
					"raftIndex": raftIndex,
					"input":     sum.input.String(),
					"output":    sum.output.String(),
				})

				return fmt.Errorf(
					"aggregated volume imbalance for ledger %q asset %s color %q at raft index %d: input=%s output=%s",
					ledgerName, key.asset, key.color, raftIndex, sum.input.String(), sum.output.String(),
				)
			}

			// Log aggregated totals for every checked ledger/asset.
			// This traces the exact entry where cumulative volumes diverge.
			logger.WithFields(map[string]any{
				"ledger":    ledgerName,
				"asset":     key.asset,
				"color":     key.color,
				"raftIndex": raftIndex,
				"input":     sum.input.String(),
				"output":    sum.output.String(),
			}).Tracef("SENTINEL: aggregated volume OK")
		}
	}

	return nil
}

// dumpPerAccountVolumes logs every individual account volume for the given
// ledger and asset. Called when an aggregated imbalance is detected.
func dumpPerAccountVolumes(
	store dal.PebbleReader,
	volumeAttr *attributes.Attribute[*raftcmdpb.VolumePair],
	ledgerName string,
	asset string,
	raftIndex uint64,
	logger logging.Logger,
) {
	ledgerPrefix := make([]byte, dal.LedgerNameFixedSize)
	copy(ledgerPrefix, ledgerName)

	iter, err := volumeAttr.NewStreamingIter(store, ledgerPrefix)
	if err != nil {
		logger.Errorf("dumpPerAccountVolumes: failed to create iterator: %v", err)

		return
	}

	var count int

	for iter.Next() {
		entry := iter.Entry()

		var vk domain.VolumeKey
		if err := vk.Unmarshal(entry.CanonicalKey); err != nil {
			logger.Errorf("dumpPerAccountVolumes: unmarshal error: %v", err)

			continue
		}

		if vk.Asset != asset {
			continue
		}

		inputVal := entry.Value.GetInput().ToBigInt()
		outputVal := entry.Value.GetOutput().ToBigInt()

		logger.WithFields(map[string]any{
			"ledger":       ledgerName,
			"account":      vk.Account,
			"asset":        vk.Asset,
			"color":        vk.Color,
			"input":        inputVal.String(),
			"output":       outputVal.String(),
			"canonicalKey": hex.EncodeToString(entry.CanonicalKey),
			"raftIndex":    raftIndex,
		}).Errorf("VOLUME DUMP: per-account volume at imbalance")

		count++
	}

	if err := iter.Close(); err != nil {
		logger.Errorf("dumpPerAccountVolumes: close error: %v", err)
	}

	if err := iter.Err(); err != nil {
		logger.Errorf("dumpPerAccountVolumes: iteration error: %v", err)
	}

	logger.WithFields(map[string]any{
		"ledger":    ledgerName,
		"asset":     asset,
		"raftIndex": raftIndex,
		"count":     count,
	}).Errorf("VOLUME DUMP: total accounts dumped for imbalanced asset")
}

// dumpCacheVsPebbleCoherence compares the in-memory volume cache (gen0 + gen1)
// against the 0xFF Pebble cache zone. Logs the sizes and any keys that are in
// one but not the other. Called only on sentinel check failure.
func dumpCacheVsPebbleCoherence(
	store dal.PebbleReader,
	c *cache.Cache,
	raftIndex uint64,
	logger logging.Logger,
) {
	currentGen := c.CurrentGeneration()
	gen0Byte := byte(currentGen % 2)
	gen1Byte := byte((currentGen + 1) % 2)

	// Count in-memory entries
	memGen0 := c.Volumes.Gen0().Size()
	memGen1 := c.Volumes.Gen1().Size()

	// Count 0xFF entries for each gen byte
	pebbleGen0 := countCacheZoneEntries(store, gen0Byte, dal.SubAttrVolume)
	pebbleGen1 := countCacheZoneEntries(store, gen1Byte, dal.SubAttrVolume)

	// Count 0xF1 attribute entries (ground truth)
	pebbleAttr := countAttributeEntries(store, dal.SubAttrVolume)

	logger.WithFields(map[string]any{
		"raftIndex":         raftIndex,
		"currentGeneration": currentGen,
		"gen0Base":          c.BaseIndex.Gen0,
		"gen1Base":          c.BaseIndex.Gen1,
		"memGen0":           memGen0,
		"memGen1":           memGen1,
		"pebbleGen0_0xFF":   pebbleGen0,
		"pebbleGen1_0xFF":   pebbleGen1,
		"pebbleAttr_0xF1":   pebbleAttr,
		"memTotal":          memGen0 + memGen1,
		"pebbleTotal_0xFF":  pebbleGen0 + pebbleGen1,
	}).Errorf("CACHE COHERENCE: volume cache vs Pebble sizes")

	// Find keys in memory but NOT in 0xFF (the smoking gun for the bug)
	inMemNotInPebble := 0

	for id := range c.Volumes.Gen0().Iter() {
		if !cacheZoneHasKey(store, gen0Byte, dal.SubAttrVolume, id) {
			inMemNotInPebble++
			if inMemNotInPebble <= 10 {
				logger.WithFields(map[string]any{
					"id":  fmt.Sprintf("%x", id),
					"gen": "gen0",
				}).Errorf("CACHE COHERENCE: key in memory gen0 but NOT in 0xFF")
			}
		}
	}

	for id := range c.Volumes.Gen1().Iter() {
		if !cacheZoneHasKey(store, gen1Byte, dal.SubAttrVolume, id) {
			inMemNotInPebble++
			if inMemNotInPebble <= 10 {
				logger.WithFields(map[string]any{
					"id":  fmt.Sprintf("%x", id),
					"gen": "gen1",
				}).Errorf("CACHE COHERENCE: key in memory gen1 but NOT in 0xFF")
			}
		}
	}

	logger.WithFields(map[string]any{
		"inMemNotInPebble": inMemNotInPebble,
	}).Errorf("CACHE COHERENCE: summary (keys in memory but missing from 0xFF)")
}

func countCacheZoneEntries(store dal.PebbleReader, genByte, cacheType byte) uint64 {
	lower := []byte{dal.ZoneCache, genByte, cacheType}
	upper := []byte{dal.ZoneCache, genByte, cacheType + 1}

	iter, err := store.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return 0
	}

	var count uint64
	for iter.First(); iter.Valid(); iter.Next() {
		if len(iter.Key()) >= 3+16 {
			count++
		}
	}

	_ = iter.Close()

	return count
}

func countAttributeEntries(store dal.PebbleReader, attrType byte) uint64 {
	lower := []byte{dal.ZoneAttributes, attrType}
	upper := []byte{dal.ZoneAttributes, attrType + 1}

	iter, err := store.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return 0
	}

	var count uint64
	for iter.First(); iter.Valid(); iter.Next() {
		count++
	}

	_ = iter.Close()

	return count
}

func cacheZoneHasKey(store dal.PebbleReader, genByte, cacheType byte, id attributes.U128) bool {
	var key [3 + 16]byte
	key[0] = dal.ZoneCache
	key[1] = genByte
	key[2] = cacheType
	copy(key[3:], id[:])

	_, closer, err := store.Get(key[:])
	if err != nil {
		return false
	}

	_ = closer.Close()

	return true
}

// volumeUpdateDecreased selects the first monotonicity violation while the
// order buffer is available. Reporting remains deferred until Merge.
func volumeUpdateDecreased(update attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) bool {
	if !update.Old.IsDefined() || update.Old.Value() == nil {
		return false
	}
	var oldInput, oldOutput, newInput, newOutput uint256.Int
	update.Old.Value().GetInput().IntoUint256(&oldInput)
	update.Old.Value().GetOutput().IntoUint256(&oldOutput)
	update.New.GetInput().IntoUint256(&newInput)
	update.New.GetOutput().IntoUint256(&newOutput)

	return newInput.Lt(&oldInput) || newOutput.Lt(&oldOutput)
}
