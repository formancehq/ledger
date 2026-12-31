package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"math/bits"
	"slices"
	"strings"

	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attribution"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	domainreplay "github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/incarnationprojection"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/bitset"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const progressInterval = 100

// Checker verifies store integrity by replaying logs and comparing derived state.
type Checker struct {
	store  *dal.Store
	attrs  *attributes.Attributes
	logger logging.Logger
}

// NewChecker creates a new Checker. Audit verification reads the committed
// secret from the same pinned store snapshot as the history.
func NewChecker(store *dal.Store, attrs *attributes.Attributes, logger logging.Logger) *Checker {
	return &Checker{
		store:  store,
		attrs:  attrs,
		logger: logger,
	}
}

// logPrefixUpperBound is the exclusive upper bound covering EVERY Log row.
//
// Named here because the log loop and its fixtures both need it, but the rule
// is the DAL's: never bound a sequence-keyed prefix scan with a run of 0xFF
// bytes. Pebble's IterOptions.UpperBound is exclusive, so such a bound is
// byte-identical to the key at math.MaxUint64 and excludes exactly that row —
// which for this pass meant a row planted at the top of the key space was
// invisible to the one pass built to see planted rows, the twin of the reserved
// sequence 0 the log loop reports below. See dal.PrefixUpperBound.
func logPrefixUpperBound() []byte {
	return dal.DefaultBucketZoneUpperBound(dal.BucketZoneHistory, dal.SubHistoryLog)
}

// readHighestLogKey returns the greatest Log KEY sequence in the store, or 0
// when it holds no Log row. Read off the key, never off the value's `sequence`
// field — see the head comment in pinCheckSnapshot.
func readHighestLogKey(reader dal.PebbleReader) (uint64, error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: dal.DefaultBucketKey(dal.BucketZoneHistory, dal.SubHistoryLog),
		UpperBound: logPrefixUpperBound(),
	})
	if err != nil {
		return 0, fmt.Errorf("creating log head iterator: %w", err)
	}

	defer func() { _ = iter.Close() }()

	if !iter.Last() {
		return 0, iter.Error()
	}

	key := dal.StripBucketPrefix(iter.Key())
	if len(key) != 10 {
		return 0, fmt.Errorf("malformed log key of %d bytes", len(key))
	}

	return binary.BigEndian.Uint64(key[2:]), nil
}

// auditComparableLog removes technical fields that cannot be reproduced from
// the chain-bound business order. Query-checkpoint applied_index is Raft execution metadata and is
// checked separately against the checkpoint projection.
func auditComparableLog(log *commonpb.Log, sequence uint64) *commonpb.Log {
	ret := log.CloneVT()
	ret.Sequence = sequence
	if cp := ret.GetPayload().GetCreatedQueryCheckpoint(); cp != nil {
		cp.AppliedIndex = 0
	}

	return ret
}

// auditReplayLogWithExecutionMetadata keeps the audit-derived business payload
// while carrying forward execution metadata that the audit order does not bind.
// This makes downstream projection checks compare the stored checkpoint row to
// its source Log row instead of to the audit replayer's necessarily-zero value.
func auditReplayLogWithExecutionMetadata(expected, stored *commonpb.Log) *commonpb.Log {
	ret := expected.CloneVT()
	if expectedCP := ret.GetPayload().GetCreatedQueryCheckpoint(); expectedCP != nil {
		if storedCP := stored.GetPayload().GetCreatedQueryCheckpoint(); storedCP != nil {
			expectedCP.AppliedIndex = storedCP.GetAppliedIndex()
		}
	}

	return ret
}

// emitSequenceGapRun reports one contiguous run of missing log sequences as a
// single event. The single-sequence wording is kept verbatim: an isolated hole
// is the common case, and it reads better than a range of one.
func emitSequenceGapRun(first, last uint64, callback func(*servicepb.CheckStoreEvent)) {
	if first == last {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SEQUENCE_GAP,
			fmt.Sprintf("log sequence %d is missing", first), first, "", "", ""))

		return
	}

	callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SEQUENCE_GAP,
		fmt.Sprintf("log sequences %d..%d are missing (%d logs)", first, last, last-first+1),
		first, "", "", ""))
}

// Check verifies the store integrity and calls the callback for each event.
// It verifies:
// 1. Log sequence continuity: no interior gaps, log key/value sequence agreement, and the stored log bound against the audited log range
// 2. BLAKE3 hash chain integrity
// 3. Reversion invariants (no double reverts, valid revert targets)
// 4. Volume consistency (input/output per account/asset)
// 5. Account metadata consistency
// 6. Transaction update consistency.
//
// Every pass runs whatever the log count: a history made only of rejected
// proposals holds audit entries and no logs, and its chain must still be
// verified (EN-1526).
// Snapshots, audit verification, log replay, and projection comparisons run
// in that order; each phase preserves the event order of its checks.
func (c *Checker) Check(ctx context.Context, callback func(*servicepb.CheckStoreEvent)) error {
	snap, storedMaxLogSeq, err := c.pinCheckSnapshot()
	if err != nil {
		return err
	}
	defer func() { _ = snap.Close() }()
	// Allocate replay storage before the audit walk, as in the original check.
	replay, err := newReplayStore()
	if err != nil {
		return fmt.Errorf("creating replay store: %w", err)
	}
	defer func() { _ = replay.Close() }()

	folds, auditExpected, err := c.verifyCheckAudit(ctx, snap, callback)
	if err != nil {
		return err
	}

	state, err := c.replayLogs(ctx, snap, replay, storedMaxLogSeq, auditExpected, folds.bounds, callback)
	if err != nil {
		return err
	}

	if err := c.compareProjections(ctx, snap, storedMaxLogSeq, auditExpected.skips, folds, state, callback); err != nil {
		return err
	}
	// An incomplete audit chain cannot authenticate a reconstructed projection.
	if !auditExpected.boundaries.complete {
		return nil
	}
	err = incarnationprojection.Verify(ctx, snap, c.logger)
	if mismatch, ok := errors.AsType[*incarnationprojection.ProjectionMismatch](err); ok {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_ACCOUNT_INCARNATION_MISMATCH, mismatch.Error(), 0, "", "", ""))

		return nil
	}

	return err
}

// checkReplayState contains the audit-derived projections produced by the single
// forward log scan. Its fields are private to the checker phases.
type checkReplayState struct {
	replay                  *replayStore
	observed                storedLogObservations
	knownLedgers            map[string]struct{}
	ledgerRevertedTxIDs     map[string]*bitset.Bitset
	expectedIndexes         map[domain.IndexKey]*commonpb.Index
	deletedInReplay         map[string]struct{}
	boundaries              auditBoundaryExpectation
	numscripts              *numscriptProjection
	derivedLiveCheckpoints  map[uint64]*commonpb.CreatedQueryCheckpointLog
	nextQueryCheckpointID   uint64
	queryCheckpointSchedule string
}

// pinCheckSnapshot reads the log head and all subsequent checker inputs from
// one primary-store snapshot.
func (c *Checker) pinCheckSnapshot() (*dal.ReadHandle, uint64, error) {
	// Take a point-in-time snapshot so that log iteration and live attribute
	// reads see the same committed state. Without this, entries committed
	// between the log scan and the attribute scan cause false-positive
	// mismatches (the live volumes include effects of logs the replay never saw).
	snap, err := c.store.NewReadHandle()
	if err != nil {
		return nil, 0, fmt.Errorf("creating read snapshot: %w", err)
	}

	// The last log key supplies the progress total and the stored side of
	// the audit-derived bound comparison. Both scans use this pinned snapshot.
	storedMaxLogSeq, err := readHighestLogKey(snap)
	if err != nil {
		_ = snap.Close()

		return nil, 0, fmt.Errorf("getting last sequence: %w", err)
	}

	return snap, storedMaxLogSeq, nil
}

// verifyCheckAudit verifies the complete audit chain, including histories
// containing only rejected proposals and no log rows.
func (c *Checker) verifyCheckAudit(ctx context.Context, snap dal.PebbleReader, callback func(*servicepb.CheckStoreEvent)) (chainVerifierFolds, *auditVerification, error) {
	// One owner retains the skip expectations and timelines across audit
	// observation, isolated replay reconciliation and projection checks.
	skips := newSkipVerifier()

	// The coverage verifiers the audit walk folds into. Grouped because they
	// share one suppression contract, not merely because they travel together —
	// see chainVerifierFolds.
	folds := newChainVerifierFolds()

	// Verify the audit hash chain before log replay. This iterates every
	// audit entry and recomputes each hash from the stored orders. Populates
	// skip expectations and audit-chain timelines onto the owner
	// and the signing orders onto `signing`.
	auditKey, err := query.ReadAuditKey(snap)
	if err != nil {
		return chainVerifierFolds{}, nil, fmt.Errorf("reading audit key for checker: %w", err)
	}
	auditHead, err := query.ReadLastAuditEntry(snap)
	if err != nil {
		return chainVerifierFolds{}, nil, fmt.Errorf("reading audit head for checker: %w", err)
	}
	if auditHead != nil && auditKey == nil {
		return chainVerifierFolds{}, nil, errors.New("audit key missing while history exists")
	}
	if err := c.verifyAuditItems(ctx, snap, callback); err != nil {
		return chainVerifierFolds{}, nil, fmt.Errorf("verifying audit item membership: %w", err)
	}
	auditExpected, err := c.verifyAuditHashChain(ctx, snap, string(auditKey), skips, folds, callback)
	if err != nil {
		return chainVerifierFolds{}, nil, fmt.Errorf("verifying audit hash chain: %w", err)
	}

	return folds, auditExpected, nil
}

// replayLogs scans the pinned primary snapshot once and derives the state used
// by the projection checks. The audit-derived logs remain the business oracle.
func (c *Checker) replayLogs(ctx context.Context, snap dal.PebbleReader, replay *replayStore, storedMaxLogSeq uint64, auditExpected *auditVerification, bounds *logBoundsVerifier, callback func(*servicepb.CheckStoreEvent)) (*checkReplayState, error) {
	skips := auditExpected.skips

	// State tracked during log replay
	var (
		// Audit-derived set of live ledgers (CreateLedger seen, no later
		// DeleteLedger), used by log replay and ledger-scoped comparisons.
		knownLedgers = make(map[string]struct{})
		// Per-ledger reversion tracking using bitsets (1 bit per tx ID)
		ledgerKnownTxIDs    = make(map[string]*bitset.Bitset)
		ledgerRevertedTxIDs = make(map[string]*bitset.Bitset)
		// Expected SubAttrIndex registry state: advanced by the replayed
		// CreateIndex / DropIndex / RemovedMetadataFieldType / DeleteLedger
		// logs. The checker compares this against the stored projection in
		// compareIndexes. Presence + identity (Ledger, Id) are the fields we
		// can re-derive.
		expectedIndexes = make(map[domain.IndexKey]*commonpb.Index)
		// Ledgers that had a DeleteLedger log replayed in the verified
		// range. Lets index, Numscript and mirror-position comparisons name
		// the cause when a stored row survives a replayed deletion.
		deletedInReplay = make(map[string]struct{})
		numscripts      = newNumscriptProjection()

		// derivedLiveCheckpoints is the audit-derived set of live query checkpoints
		// (cluster-global), keyed by id with the CreatedQueryCheckpoint log as the
		// value so max_sequence / created_at can be verified. A create sets the
		// entry, a later delete removes it. compareQueryCheckpoints diffs it
		// against the stored rows both ways, contents included.
		derivedLiveCheckpoints  = make(map[uint64]*commonpb.CreatedQueryCheckpointLog)
		nextQueryCheckpointID   = uint64(1)
		queryCheckpointSchedule string
	)

	var replayWriter domainreplay.Writer = replay
	// Pass 1: Single forward iterator over all logs.
	logIter, err := query.ReadLogsSinceRaw(ctx, snap, 0)
	if err != nil {
		return nil, fmt.Errorf("creating log iterator: %w", err)
	}

	defer func() { _ = logIter.Close() }()

	expectedSeq := uint64(1)

	// What the loop measures about the stored rows, for logBoundsVerifier.compare
	// below. Each sequence is obtained from its primary log key,
	// independently of the payload.
	//
	// highestKey is filled in from the pre-loop read rather than accumulated:
	// same pinned snapshot, same bounds, so the two cannot disagree, and
	// progress needs the value before the loop starts.
	observed := storedLogObservations{highestKey: storedMaxLogSeq}

	// The audit fold ran above, so the bound is already final here and every
	// row can be classified as it is read. `boundSound` is false once the
	// derivation was suppressed; the bound is then unknown rather than 0, so
	// nothing below may classify against it — compare() short-circuits to
	// LOG_VERIFICATION_INCOMPLETE and never reads these counts.
	auditedBound, boundSound := bounds.auditedBound()

	// Position reported by the most recent in-loop progress event, and whether
	// any fired. The final event after the loop is emitted only when it would
	// report a position no in-loop event already reported: the highest log key
	// can itself be a multiple of progressInterval, and then both emits carry
	// the same LogsChecked and a consumer sees the head arrive twice.
	var (
		lastProgressSeq uint64
		progressEmitted bool
	)

	for logIter.First(); logIter.Valid(); logIter.Next() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		seq := logIter.Sequence()

		// Rows above the bound are COUNTED, not measured by the width of the
		// interval they sit in: a sparse injection occupies a wide range with
		// few rows. Rows at or below it carry the deleted-tail comparison, which
		// is why a planted row above the bound cannot move that comparison to
		// the other side and erase a genuine missing tail.
		if seq > auditedBound {
			observed.rowsAboveBound++
		} else {
			observed.highestWithinBound = seq
		}

		// Sequence 0 is not a position the FSM can allocate: FSMState.NextSequenceID
		// is seeded at 1 (internal/infra/state/fsmstate.go) and recovery only ever
		// raises it, so the audited interval starts at 1 —
		// logBoundsVerifier.observeSuccess pins the first range's minimum — and no
		// audit success range can account for a row here.
		//
		// That also makes such a row invisible to every other pass: storedMaxLogSeq
		// stays 0 and reads as an empty store, the interior gap scan below is seeded
		// at expectedSeq 1 and never looks beneath it, and logBoundsVerifier.compare
		// bounds the interval from above only. This is where its lower end is pinned.
		//
		// Reported off the KEY and unconditionally: the audit fold has not run at this
		// point, and a row at sequence 0 is unaudited whether or not the chain later
		// verifies. The row is still replayed, on the same grounds as a divergent
		// `sequence` field below.
		if seq == 0 {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_UNAUDITED,
				"log sequence 0 has no audited origin: audited log sequences form an interval "+
					"starting at 1, so a log at sequence 0 was allocated by no proposal",
				seq, "", "", ""))
		}

		// 1. Detect gaps. Reported as one event per contiguous RUN, not one per
		// sequence. Per-sequence emission is unbounded in the size of the hole,
		// and the hole is attacker-chosen: a single Log row forged at a high key
		// makes the run emit that many events before it can reach any other
		// finding. Aggregating bounds the emission by the number of runs, which
		// is bounded by the number of stored rows.
		//
		// A hole is INTERIOR only when the row closing it is itself inside the
		// audited range. That is what makes this scan's claim — these positions
		// held rows and no longer do — evidence rather than guesswork: the chain
		// accounts for the row above the hole, so it accounts for the hole too.
		//
		// A row ABOVE the bound closes nothing. The FSM allocated nothing up
		// there, so the run beneath it is not a hole between two audited rows;
		// it is the audited tail, and logBoundsVerifier.compare owns that,
		// measuring it from the highest row still inside the bound. Letting this
		// scan report it as well would describe the same missing tail twice, and
		// would describe positions the chain never allocated as lost rows — one
		// forged row near the top of the key space would report almost the whole
		// uint64 range as missing logs.
		//
		// A bound of 0 is not a bound. It means the chain accounts for no log at
		// all — a store with no audit history, or one whose successes were all
		// log-less — so there is no audited range to be inside of, and the holes
		// are reported as they are found. Same when the derivation was
		// suppressed: the bound is unknown, not zero, and the pre-existing
		// behaviour is the honest one. Neither case is unbounded, because the
		// aggregation above makes each run a single event either way.
		if expectedSeq < seq && (!boundSound || auditedBound == 0 || seq <= auditedBound) {
			emitSequenceGapRun(expectedSeq, seq-1, callback)
		}

		if seq == ^uint64(0) {
			expectedSeq = seq
		} else {
			nextExpectedSeq, exhausted := domain.CheckedNextSequence(seq, domain.SequenceCounterLog)
			if exhausted != nil {
				return nil, fmt.Errorf("checking log sequence %d: %w", seq, exhausted)
			}
			expectedSeq = nextExpectedSeq
		}

		log := &commonpb.Log{}
		if err := logIter.DecodeLog(log); err != nil {
			return nil, fmt.Errorf("reading log %d value: %w", seq, err)
		}
		storedLog := log

		// The lookup key and its resolved log must agree on sequence. The
		// embedded log is hash-bound; the secondary lookup key is not. Use
		// the key's sequence for the row inventory and report disagreement
		// separately from the independently replayed content check.
		if log.GetSequence() != seq {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_SEQUENCE_MISMATCH,
				fmt.Sprintf("log at key sequence %d carries sequence %d in its stored value", seq, log.GetSequence()),
				seq, "", "", ""))
		}

		// The audit chain is the business oracle. Replaying its verified orders
		// through the canonical processor produced the expected Log projection
		// before this scan began. Compare the stored row to that result, then use
		// only the audit-derived log below when building expected projections.
		// This prevents a coordinated edit of a Log payload and its derived rows
		// from validating itself circularly.
		if expectedLog, ok := auditExpected.logs[seq]; ok {
			if !auditComparableLog(storedLog, seq).EqualVT(auditComparableLog(expectedLog, seq)) {
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_PAYLOAD_MISMATCH,
					fmt.Sprintf("stored log %d payload differs from the log derived from its chain-verified audit order", seq),
					seq, "", "", ""))
			}
			log = auditReplayLogWithExecutionMetadata(expectedLog, storedLog)
		}

		// Hash chain verification is now done via audit entries (see audit hash pass below).

		// 2. Replay log to update expected state
		numscripts.observe(log)
		if log.GetPayload() != nil {
			switch payload := log.GetPayload().GetType().(type) {
			case *commonpb.LogPayload_CreateLedger:
				if payload.CreateLedger != nil {
					name := payload.CreateLedger.GetName()
					knownLedgers[name] = struct{}{}
				}
			case *commonpb.LogPayload_DeleteLedger:
				if payload.DeleteLedger != nil {
					name := payload.DeleteLedger.GetName()
					delete(knownLedgers, name)

					// DeleteLedger physically purges the ledger's rows in the
					// same apply (WriteSet.Merge phase 4) — mirror it on the
					// replayed expectations, or the volume/metadata/tx/reference
					// comparisons would expect data the store correctly lacks.
					if err := replay.deleteLedgerData(name); err != nil {
						return nil, fmt.Errorf("purging replay rows for deleted ledger %q: %w", name, err)
					}
					deletedInReplay[name] = struct{}{}

					// DeleteLedger purges every SubAttrIndex entry scoped to
					// this ledger via the same-apply Pebble range delete
					// (batch.deleteLedgerData). Mirror the cascade on the
					// expected projection so a stored entry that survives a
					// ledger deletion still surfaces as a mismatch.
					for key := range expectedIndexes {
						if key.LedgerName == name {
							delete(expectedIndexes, key)
						}
					}
				}
			case *commonpb.LogPayload_CreatedQueryCheckpoint:
				if cp := payload.CreatedQueryCheckpoint; cp != nil {
					derivedLiveCheckpoints[cp.GetCheckpointId()] = cp
					if cp.GetCheckpointId() >= nextQueryCheckpointID {
						nextQueryCheckpointID = cp.GetCheckpointId() + 1
					}
				}
			case *commonpb.LogPayload_DeletedQueryCheckpoint:
				if cp := payload.DeletedQueryCheckpoint; cp != nil {
					delete(derivedLiveCheckpoints, cp.GetCheckpointId())
				}
			case *commonpb.LogPayload_SetQueryCheckpointSchedule:
				queryCheckpointSchedule = payload.SetQueryCheckpointSchedule.GetCron()
			case *commonpb.LogPayload_DeleteQueryCheckpointSchedule:
				queryCheckpointSchedule = ""
			case *commonpb.LogPayload_CreateBucketIndex:
				id := payload.CreateBucketIndex.GetId()
				expectedIndexes[indexes.KeyFor("", id)] = &commonpb.Index{
					Id: id, CreatedAt: auditExpected.bucketIndexCreatedAt[seq],
				}
			case *commonpb.LogPayload_DropBucketIndex:
				delete(expectedIndexes, indexes.KeyFor("", payload.DropBucketIndex.GetId()))
			case *commonpb.LogPayload_Apply:
				if payload.Apply != nil {
					ledgerName := payload.Apply.GetLedgerName()

					if _, ok := knownLedgers[ledgerName]; !ok {
						callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_UNKNOWN_LEDGER,
							fmt.Sprintf("log %d references unknown ledger %q", seq, ledgerName),
							seq, ledgerName, "", ""))

						continue
					}

					if payload.Apply.GetLog() != nil && payload.Apply.GetLog().GetData() != nil {
						skips.verifySavedMetadata(ledgerName, seq, payload.Apply.GetLog().GetData(), callback)

						data := payload.Apply.GetLog().GetData()
						if err := domainreplay.ReplayLedgerLog(ledgerName, seq, data, payload.Apply.GetLog().GetDate(), auditExpected.transactionUpdatedAt[seq], replayWriter); err != nil {
							return nil, fmt.Errorf("replaying log %d: %w", seq, err)
						}

						if err := compareTransactionPostCommitVolumes(ledgerName, seq, payload.Apply.GetLog().GetData(), replay, callback); err != nil {
							return nil, fmt.Errorf("verifying post-commit volumes for log %d: %w", seq, err)
						}

						// Index registry derivation: every CreateIndex /
						// DropIndex / RemovedMetadataFieldType log entry
						// shifts the expected SubAttrIndex projection.
						// Per-replica build progress lives in
						// IndexVersionState and is not tracked here —
						// compareIndexes verifies presence + identity only.
						//
						// Account builtin indexes (e.g. ACCT_BUILTIN_INDEX_ASSET)
						// are verified here at registry level (presence + identity)
						// like every other index. Readstore *contents* (the
						// asset→account entries) are intentionally NOT re-derived:
						// no index type has content verification today; adding it is
						// a cross-cutting invariant-#8 effort tracked separately.
						switch d := payload.Apply.GetLog().GetData().GetPayload().(type) {
						case *commonpb.LedgerLogPayload_CreateIndex:
							if id := d.CreateIndex.GetId(); id != nil {
								key := domain.IndexKey{
									LedgerName: ledgerName,
									Canonical:  indexes.Canonical(id),
								}
								expectedIndexes[key] = &commonpb.Index{Id: id, Ledger: ledgerName, ControllerId: d.CreateIndex.GetControllerId()}
							}
						case *commonpb.LedgerLogPayload_DropIndex:
							if id := d.DropIndex.GetId(); id != nil {
								key := domain.IndexKey{
									LedgerName: ledgerName,
									Canonical:  indexes.Canonical(id),
								}
								delete(expectedIndexes, key)
							}
						case *commonpb.LedgerLogPayload_RemovedMetadataFieldType:
							// processRemoveMetadataFieldType cascades into a
							// DropIndex when an index was attached to the
							// removed field; the dropped id rides on the log
							// so the cascade is auditable.
							if id := d.RemovedMetadataFieldType.GetDroppedIndex(); id != nil {
								key := domain.IndexKey{
									LedgerName: ledgerName,
									Canonical:  indexes.Canonical(id),
								}
								delete(expectedIndexes, key)
							}
						}

						checkReversionInvariants(ledgerName, seq, payload.Apply.GetLog().GetData(), ledgerKnownTxIDs, ledgerRevertedTxIDs, callback)

						skips.verifySkippedOrder(ledgerName, seq, payload.Apply.GetLog().GetData(), callback)
					}
				}
			}
		}

		// Elision guard: run at every seq (outside the payload switch) so
		// it also fires for tampered projections that never reach the
		// well-formed Apply branch above — non-Apply payloads, nil
		// Apply.Log, or nil Data — where verifySkippedOrder is unreachable.
		skips.verifyElision(seq, log, callback)

		// Emit progress periodically. The run's final position is emitted after
		// the loop, so there is no `seq == storedMaxLogSeq` case here — it would
		// only duplicate that event. Record what was reported so the final
		// emit can tell whether it still has anything to say.
		if seq%progressInterval == 0 {
			lastProgressSeq, progressEmitted = seq, true

			callback(&servicepb.CheckStoreEvent{
				Type: &servicepb.CheckStoreEvent_Progress{
					Progress: &servicepb.CheckStoreProgress{
						LogsChecked: seq,
						TotalLogs:   storedMaxLogSeq,
					},
				},
			})
		}
	}

	if err := logIter.Error(); err != nil {
		return nil, fmt.Errorf("log iterator error: %w", err)
	}

	// Final position. A store with no logs reports (0, 0) here: the loop body
	// never ran, no in-loop event fired, and a run that produces no progress
	// event at all is indistinguishable from a run that never started.
	//
	// Skipped only when an in-loop event already reported this exact position,
	// which is what happens whenever the highest log key is a multiple of
	// progressInterval.
	if !progressEmitted || lastProgressSeq != storedMaxLogSeq {
		callback(&servicepb.CheckStoreEvent{
			Type: &servicepb.CheckStoreEvent_Progress{
				Progress: &servicepb.CheckStoreProgress{
					LogsChecked: storedMaxLogSeq,
					TotalLogs:   storedMaxLogSeq,
				},
			},
		})
	}

	return &checkReplayState{
		replay: replay, observed: observed,
		knownLedgers: knownLedgers, ledgerRevertedTxIDs: ledgerRevertedTxIDs,
		expectedIndexes:         expectedIndexes,
		deletedInReplay:         deletedInReplay,
		boundaries:              auditExpected.boundaries,
		numscripts:              numscripts,
		derivedLiveCheckpoints:  derivedLiveCheckpoints,
		nextQueryCheckpointID:   nextQueryCheckpointID,
		queryCheckpointSchedule: queryCheckpointSchedule,
	}, nil
}

// compareProjections checks stored rows against the completed replay and audit
// folds, in the same order in which Check historically emitted findings.
func (c *Checker) compareProjections(ctx context.Context, snap dal.PebbleReader, storedMaxLogSeq uint64, skips *skipVerifier, folds chainVerifierFolds, state *checkReplayState, callback func(*servicepb.CheckStoreEvent)) error {
	replay := state.replay
	observed := state.observed
	knownLedgers := state.knownLedgers
	ledgerRevertedTxIDs := state.ledgerRevertedTxIDs
	expectedIndexes := state.expectedIndexes
	deletedInReplay := state.deletedInReplay
	derivedLiveCheckpoints := state.derivedLiveCheckpoints
	signing, bounds := folds.signing, folds.bounds

	c.compareVolumes(ctx, snap, replay, callback)
	c.compareMetadata(ctx, snap, replay, callback)
	// A truncated audit fold yields no updated_at expectation past the break.
	_, auditComplete := bounds.auditedBound()
	c.compareTransactions(ctx, snap, replay, auditComplete, callback)

	c.compareIndexes(compareIndexesScope{
		reader:          snap,
		expected:        expectedIndexes,
		deletedInReplay: deletedInReplay,
	}, callback)

	c.compareMirrorV2LogID(snap, skips.auditedMirrorV2LogIDs(), deletedInReplay, callback)

	// Compare the highest stored log key against the range the audit chain
	// accounts for. This is the only pass that can see a deleted log TAIL: the
	// interior gap scan above needs a surviving row above the hole, and every
	// projection rebuilt from the surviving prefix is self-consistent.
	bounds.compare(observed, callback)

	if err := folds.ledgerPolicy.compare(snap, c.attrs, callback); err != nil {
		return err
	}

	// A verified prefix cannot justify final allocation state. The canonical
	// audit replay exports its boundaries only when the whole replay completed.
	if state.boundaries.complete {
		if err := c.compareBoundaries(ctx, snap, state.boundaries.ledgers, callback); err != nil {
			return err
		}
	}

	if err := c.compareReferences(ctx, snap, replay, knownLedgers, callback); err != nil {
		return err
	}

	// The signing projections are cluster-global, not per-ledger, so they can
	// hold rows over a store with no logs at all — and every successful signing
	// order writes a log (processOrder gives each returned payload a global
	// sequence), so a log-less store proves the audit registered no key. The
	// expectation is then legitimately empty and every stored row is unaudited:
	// skipping the comparison would hide exactly the injected-key class this
	// pass exists to report.
	if err := signing.compare(snap, callback); err != nil {
		return fmt.Errorf("comparing signing projections: %w", err)
	}

	if err := folds.ledgerMetadata.compare(snap, c.attrs, callback); err != nil {
		return fmt.Errorf("comparing ledger metadata: %w", err)
	}

	if err := c.compareReversions(snap, ledgerRevertedTxIDs, knownLedgers, callback); err != nil {
		return err
	}

	state.numscripts.compare(snap, c.attrs, deletedInReplay, callback)

	// Cluster-global too. Over a store with no logs derivedLiveCheckpoints is
	// empty and every stored SubBucketQueryCheckpoint row is therefore unaudited;
	// diffing against the empty derived set reports it, where skipping would
	// load the injected row into LiveQueryCheckpointIDs unchecked (EN-1515).
	if err := c.compareQueryCheckpoints(snap, derivedLiveCheckpoints, callback); err != nil {
		return err
	}
	if state.boundaries.complete {
		if err := c.compareQueryCheckpointControls(snap, state.nextQueryCheckpointID, state.queryCheckpointSchedule, callback); err != nil {
			return err
		}
	}

	return nil
}

// compareQueryCheckpointControls checks the allocator and scheduler values
// against the complete audited checkpoint and schedule log history.
func (c *Checker) compareQueryCheckpointControls(reader dal.PebbleReader, expectedNext uint64, expectedSchedule string, callback func(*servicepb.CheckStoreEvent)) error {
	next, err := query.ReadNextQueryCheckpointID(reader)
	if err != nil {
		return fmt.Errorf("reading next query checkpoint ID: %w", err)
	}
	if next != expectedNext {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_QUERY_CHECKPOINT_MISMATCH,
			fmt.Sprintf("stored next query checkpoint ID %d does not match audited allocation %d", next, expectedNext), 0, "", "", ""))
	}
	schedule, err := query.ReadQueryCheckpointSchedule(reader)
	if err != nil {
		return fmt.Errorf("reading query checkpoint schedule: %w", err)
	}
	if schedule != expectedSchedule {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_QUERY_CHECKPOINT_MISMATCH,
			fmt.Sprintf("stored query checkpoint schedule %q does not match audited schedule %q", schedule, expectedSchedule), 0, "", "", ""))
	}

	return nil
}

// compareIndexesScope carries the stored projection under judgement plus the
// oracle terms compareIndexes compares it against.
type compareIndexesScope struct {
	// reader is the primary-store snapshot the registry is read from.
	reader dal.PebbleReader
	// expected is the audit-derived registry state: the replayed CreateIndex /
	// DropIndex / RemovedMetadataFieldType / DeleteLedger delta.
	expected map[domain.IndexKey]*commonpb.Index
	// deletedInReplay names ledgers whose DeleteLedger log was replayed in the
	// verified range. Only used to give a surviving entry a more precise message
	// than the generic unmatched one.
	deletedInReplay map[string]struct{}
}

// compareIndexes emits INDEX_MISMATCH events when the stored SubAttrIndex
// registry diverges from the set the checker re-derived from the audit-bound
// CreateIndex / DropIndex / RemovedMetadataFieldType / DeleteLedger logs.
// Four failure shapes are surfaced:
//
//   - stored key that does not round-trip to its decoded IndexKey's canonical
//     encoding → "noncanonical key"; such a row never satisfies an expected
//     entry, so the expected entry is also reported missing
//   - stored entry that has no matching audit-derived CreateIndex (or survives
//     a DropIndex / RemoveMetadataFieldType cascade / ledger deletion) →
//     "no matching audit entry"
//   - audit-derived expected entry that the registry never produced → "missing"
//   - identity drift: stored Ledger or Id field disagrees with the audit
//     payload that produced the entry → "diverges from audit-derived"
//
// Membership is decided by the physical key alone. A stored value without an
// Id is malformed identity, never a reason to skip the row.
//
// Bucket-scoped entries (LedgerName == "") are skipped after the key checks
// because no audit-chain producer exists for them today (#436 reserved).
// Drift on those is invisible to this pass until the bucket-scoped producer
// lands and threads an audit-bound order through the same machinery.
//
// There is no unmatched-row tolerance: an unmatched stored entry is a hard
// mismatch against the audit-derived registry.
func (c *Checker) compareIndexes(
	scope compareIndexesScope,
	callback func(*servicepb.CheckStoreEvent),
) {
	reader, expected := scope.reader, scope.expected
	deletedInReplay := scope.deletedInReplay

	iter, err := c.attrs.Index.NewStreamingIter(reader, nil)
	if err != nil {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
			fmt.Sprintf("opening index registry iterator: %v", err),
			0, "", "", "",
		))

		return
	}

	defer func() { _ = iter.Close() }()

	seen := make(map[domain.IndexKey]struct{}, len(expected))

	for iter.Next() {
		entry := iter.Entry()

		stored := entry.Value

		var key domain.IndexKey
		if err := key.Unmarshal(entry.CanonicalKey); err != nil {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
				fmt.Sprintf("stored index has unparsable canonical key %x: %v", entry.CanonicalKey, err),
				0, stored.GetLedger(), "", "",
			))

			continue
		}

		// Decoding stops at the first NUL of the ledger-name padding, so bytes
		// after it can alias a canonical key that point lookups never reach.
		if !bytes.Equal(key.Bytes(), entry.CanonicalKey) {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
				fmt.Sprintf("stored index for ledger %q id %q has noncanonical key %x", key.LedgerName, key.Canonical, entry.CanonicalKey),
				0, key.LedgerName, "", "",
			))

			continue
		}

		// Legacy reservations for other bucket index families have no audited
		// producer. Audit index declarations do.
		if key.LedgerName == "" && !strings.HasPrefix(key.Canonical, "audit:") {
			continue
		}

		seen[key] = struct{}{}

		exp, ok := expected[key]
		if !ok {
			// Ledger was deleted in the verified replay range and DeleteLedger
			// removes its rows in the same apply, so any stored SubAttrIndex
			// row for it is tampering. Reported separately from the generic
			// unmatched case only to name the cause — both are mismatches.
			if _, deleted := deletedInReplay[key.LedgerName]; deleted {
				callback(errorEvent(
					servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
					fmt.Sprintf("registry has Index entry for ledger %q with id %q surviving a replayed DeleteLedger", key.LedgerName, key.Canonical),
					0, key.LedgerName, "", "",
				))

				continue
			}

			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
				fmt.Sprintf("registry has Index entry for ledger %q with id %q that has no matching CreateIndex in the audit chain", key.LedgerName, key.Canonical),
				0, key.LedgerName, "", "",
			))

			continue
		}

		if stored.GetLedger() != exp.GetLedger() {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
				fmt.Sprintf("Index entry for ledger %q id %q: stored Ledger=%q diverges from audit-derived Ledger=%q",
					key.LedgerName, key.Canonical, stored.GetLedger(), exp.GetLedger()),
				0, key.LedgerName, "", "",
			))
		}

		if !indexes.Equal(stored.GetId(), exp.GetId()) {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
				fmt.Sprintf("Index entry for ledger %q id %q: stored Id diverges from audit-derived",
					key.LedgerName, key.Canonical),
				0, key.LedgerName, "", "",
			))
		}

		if expectedAt := exp.GetCreatedAt(); expectedAt != nil {
			storedAt := stored.GetCreatedAt()
			if storedAt == nil || storedAt.GetData() != expectedAt.GetData() {
				callback(errorEvent(
					servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
					fmt.Sprintf("Index entry for ledger %q id %q: stored CreatedAt=%d (present=%t) diverges from audit-derived CreatedAt=%d",
						key.LedgerName, key.Canonical, storedAt.GetData(), storedAt != nil, expectedAt.GetData()),
					0, key.LedgerName, "", "",
				))
			}
		}

		if stored.GetControllerId() != exp.GetControllerId() {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
				fmt.Sprintf("Index entry for ledger %q id %q: stored ControllerId diverges from audit-derived", key.LedgerName, key.Canonical),
				0, key.LedgerName, "", "",
			))
		}
	}

	if err := iter.Err(); err != nil {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
			fmt.Sprintf("scanning index registry: %v", err),
			0, "", "", "",
		))
	}

	for key := range expected {
		if _, ok := seen[key]; ok {
			continue
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INDEX_MISMATCH,
			fmt.Sprintf("audit chain expects Index entry for ledger %q id %q but the registry has no matching row",
				key.LedgerName, key.Canonical),
			0, key.LedgerName, "", "",
		))
	}
}

// compareMirrorV2LogID verifies each ledger's stored
// LedgerBoundaries.last_mirror_v2_log_id EQUALS the maximum audited
// MirrorIngest.v2_log_id for that ledger (auditedMaxima). This
// is a full invariant-#8 equality check, not a one-sided bound.
//
// Because the FSM enforces a contiguous applied prefix (processMirrorIngest
// rejects any gap), at rest the persisted high-water mark must be exactly the max
// audited v2_log_id — no more, no less. Any divergence is corruption and emits
// CHECK_STORE_ERROR_TYPE_MIRROR_V2LOGID_MISMATCH:
//   - stored > max: claims a source v2 log no audit entry recorded (future
//     ingests wrongly skipped).
//   - stored < max: the projection lost applied ground (an already-applied ingest
//     would be re-applied, doubling balances).
//
// A non-mirror ledger has stored == 0 and audited max == 0 → equal → not flagged.
// A mirror ledger corrupted to 0 has audited max > 0 → not equal → flagged. There
// is no no-backfill leniency for development clusters before v3.0.0-rc.1.
// Later releases must preserve or migrate this persisted boundary.
//
// The comparison is driven from the UNION of (a) ledgers with a stored boundary
// row and (b) ledgers with audited MirrorIngest orders (maxMirrorV2LogID > 0).
// Iterating only stored rows would silently miss a mirror ledger whose Boundary
// row was deleted/lost (audited max > 0 but no row): treated as stored 0, it is
// flagged (0 != max) instead of skipped — otherwise the disappearance of
// last_mirror_v2_log_id would go undetected and the idempotency guard would treat
// already-applied source logs as fresh.
//
// deletedInReplay names ledgers whose DeleteLedger log was replayed in the
// verified range. WriteSet.Absorb legitimately removes the Boundary row on
// ledger deletion, so the absent-row branch is suppressed for a deleted ledger:
// its missing boundary is expected, not corruption. The present-row equality
// checks (ahead/behind/corrupt-to-zero) still apply to every ledger whose row
// is present.
func (c *Checker) compareMirrorV2LogID(reader dal.PebbleReader, auditedMaxima map[string]uint64, deletedInReplay map[string]struct{}, callback func(*servicepb.CheckStoreEvent)) {
	// Collect stored last_mirror_v2_log_id per ledger from the live boundary rows.
	stored := make(map[string]uint64)

	iter, err := c.attrs.Boundary.NewStreamingIter(reader, nil)
	if err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MIRROR_V2LOGID_MISMATCH,
			fmt.Sprintf("failed to create live boundaries iterator: %v", err), 0, "", "", ""))

		return
	}

	for iter.Next() {
		entry := iter.Entry()

		var lk domain.LedgerKey
		if err := lk.Unmarshal(entry.CanonicalKey); err != nil {
			continue
		}

		if lk.Name == "" || entry.Value == nil {
			continue
		}

		stored[lk.Name] = entry.Value.GetLastMirrorV2LogId()
	}

	if err := iter.Close(); err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MIRROR_V2LOGID_MISMATCH,
			fmt.Sprintf("closing live boundaries iterator: %v", err), 0, "", "", ""))

		return
	}

	if err := iter.Err(); err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MIRROR_V2LOGID_MISMATCH,
			fmt.Sprintf("live boundaries iterator error: %v", err), 0, "", "", ""))

		return
	}

	// Compare over the union of stored rows and audited-mirror ledgers, in
	// sorted order so events are emitted deterministically. A ledger present in
	// only one set defaults to 0 on the other side (absent row → stored 0;
	// non-mirror ledger → audited max 0).
	ledgers := make(map[string]struct{}, len(stored)+len(auditedMaxima))
	for name := range stored {
		ledgers[name] = struct{}{}
	}

	for name := range auditedMaxima {
		ledgers[name] = struct{}{}
	}

	names := make([]string, 0, len(ledgers))
	for name := range ledgers {
		names = append(names, name)
	}

	slices.Sort(names)

	for _, name := range names {
		storedV2 := stored[name]
		auditedMax := auditedMaxima[name]

		if storedV2 != auditedMax {
			_, hasRow := stored[name]

			// Absent-row case for a ledger audited as DELETED: the Boundary row
			// is legitimately gone (WriteSet.Absorb removes it on deletion), so
			// this is not corruption — skip. Present-row divergences still flag.
			if !hasRow {
				if _, deleted := deletedInReplay[name]; deleted {
					continue
				}
			}

			detail := "the idempotent-replay high-water mark diverges from the audit chain"
			if !hasRow {
				detail = "the ledger has audited MirrorIngest orders but no stored boundary row (last_mirror_v2_log_id lost)"
			}

			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MIRROR_V2LOGID_MISMATCH,
				fmt.Sprintf("stored last_mirror_v2_log_id %d does not equal max audited MirrorIngest v2_log_id %d for ledger %q: %s",
					storedV2, auditedMax, name, detail),
				0, name, "", ""))
		}
	}
}

// compareQueryCheckpoints verifies the live query-checkpoint rows stored in the
// primary store (BucketZoneSettings/SubBucketQueryCheckpoint) against `derived`, the live
// set re-derived from the CreatedQueryCheckpoint / DeletedQueryCheckpoint
// logs. It emits
// CHECK_STORE_ERROR_TYPE_QUERY_CHECKPOINT_MISMATCH on:
//   - a stored row absent from the audit set (never created, or later deleted) —
//     a phantom or stale row;
//   - an audit-live checkpoint with no stored row — a lost or dropped projection;
//   - a row whose key id, max_sequence, applied_index, or created_at diverges from the
//     audit-derived value — content corruption.
//
// restored_from_backup is technical lifecycle provenance, not business intent:
// restore marks it because physical query-checkpoint directories are deliberately
// absent. The checker still verifies every audit-derived field above; the marker
// can only make the local index builder withhold an intermediate certificate.
//
// The audit-rebuild path recreates the rows (including max_sequence,
// created_at, and applied_index)
// from the logs, so a missing row is corruption, never a legitimate restore
// artifact. Stored rows are keyed by the Pebble key id, not the payload.
func (c *Checker) compareQueryCheckpoints(reader dal.PebbleReader, derived map[uint64]*commonpb.CreatedQueryCheckpointLog, callback func(*servicepb.CheckStoreEvent)) error {
	stored, err := query.ReadQueryCheckpointRows(reader)
	if err != nil {
		return fmt.Errorf("reading stored query checkpoints: %w", err)
	}

	all := make(map[uint64]struct{}, len(stored)+len(derived))
	for id := range stored {
		all[id] = struct{}{}
	}

	for id := range derived {
		all[id] = struct{}{}
	}

	ids := make([]uint64, 0, len(all))
	for id := range all {
		ids = append(ids, id)
	}

	slices.Sort(ids)

	emit := func(msg string) {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_QUERY_CHECKPOINT_MISMATCH, msg, 0, "", "", ""))
	}

	for _, id := range ids {
		row, inStored := stored[id]
		want, inDerived := derived[id]

		switch {
		case inStored && !inDerived:
			emit(fmt.Sprintf("stored query checkpoint %d is not justified by the audit chain (no CreatedQueryCheckpoint, or a later DeletedQueryCheckpoint)", id))
		case inDerived && !inStored:
			emit(fmt.Sprintf("audit chain has live query checkpoint %d but no stored row (lost or dropped projection)", id))
		default:
			if pid := row.GetCheckpointId(); pid != id {
				emit(fmt.Sprintf("stored query checkpoint keyed %d carries a mismatched payload checkpoint_id %d (corrupted row)", id, pid))
			}

			if row.GetMaxSequence() != want.GetMaxSequence() {
				emit(fmt.Sprintf("query checkpoint %d max_sequence %d does not match the audit chain %d", id, row.GetMaxSequence(), want.GetMaxSequence()))
			}

			if row.GetCreatedAt().GetData() != want.GetCreatedAt().GetData() {
				emit(fmt.Sprintf("query checkpoint %d created_at %d does not match the audit chain %d", id, row.GetCreatedAt().GetData(), want.GetCreatedAt().GetData()))
			}

			if row.GetAppliedIndex() != want.GetAppliedIndex() {
				emit(fmt.Sprintf("query checkpoint %d applied_index %d does not match the audit chain %d", id, row.GetAppliedIndex(), want.GetAppliedIndex()))
			}
		}
	}

	return nil
}

func (c *Checker) compareVolumes(ctx context.Context, reader dal.PebbleReader, replay *replayStore, callback func(*servicepb.CheckStoreEvent)) int {
	errorCount := 0

	// Collect live volumes
	liveVolumes := make(map[string]*raftcmdpb.VolumePair)

	liveIter, err := c.attrs.Volume.NewStreamingIter(reader, nil)
	if err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
			fmt.Sprintf("failed to create live volume iterator: %v", err), 0, "", "", ""))

		return 1
	}

	for liveIter.Next() {
		e := liveIter.Entry()
		liveVolumes[string(e.CanonicalKey)] = e.Value
	}

	if err := liveIter.Close(); err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
			fmt.Sprintf("closing live volume iterator: %v", err), 0, "", "", ""))

		return 1
	}

	if err := liveIter.Err(); err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
			fmt.Sprintf("live volume iterator error: %v", err), 0, "", "", ""))

		return 1
	}

	// Collect replay volume deltas
	replayDeltas := make(map[string]*raftcmdpb.VolumePair)

	replayIter, err := replay.newPrefixIter(replayPrefixVolume)
	if err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
			fmt.Sprintf("failed to create replay volume iterator: %v", err), 0, "", "", ""))

		return 1
	}

	for replayIter.First(); replayIter.Valid(); replayIter.Next() {
		canonicalKey := replayIter.Key()[1:] // strip prefix byte

		valBytes, valErr := replayIter.ValueAndErr()
		if valErr != nil {
			_ = replayIter.Close()

			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
				fmt.Sprintf("reading replay volume: %v", valErr), 0, "", "", ""))

			return 1
		}

		pair := &raftcmdpb.VolumePair{}
		if err := pair.UnmarshalVT(valBytes); err != nil {
			_ = replayIter.Close()

			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
				fmt.Sprintf("unmarshaling replay volume: %v", err), 0, "", "", ""))

			return 1
		}

		replayDeltas[string(canonicalKey)] = pair
	}

	if err := replayIter.Close(); err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
			fmt.Sprintf("closing replay volume iterator: %v", err), 0, "", "", ""))

		return 1
	}

	// Collect all keys
	allKeys := make(map[string]struct{})
	for k := range liveVolumes {
		allKeys[k] = struct{}{}
	}

	for k := range replayDeltas {
		allKeys[k] = struct{}{}
	}

	// Compare: expected = replayed state
	for key := range allKeys {
		if ctx.Err() != nil {
			return errorCount
		}

		var vk domain.VolumeKey

		if err := vk.Unmarshal([]byte(key)); err != nil {
			// A persisted volume-projection key that no longer unmarshals is a
			// corruption/tampering signal, not something to skip: silently
			// continuing would let the malformed row escape verification entirely
			// (invariant #7 — an impossible-by-design state must fail loudly). Emit
			// a store error and move on; the key cannot be parsed, so there is no
			// (ledger, account, asset) to compute an expectation against.
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
				fmt.Sprintf("unparseable volume projection key %x: %v", key, err), 0, "", "", "")) // codespell:ignore unparseable

			errorCount++

			continue
		}

		// Compute expected input/output
		expectedInput := big.NewInt(0)
		expectedOutput := big.NewInt(0)

		if delta := replayDeltas[key]; delta != nil {
			expectedInput = delta.GetInput().ToBigInt()
			expectedOutput = delta.GetOutput().ToBigInt()
		}

		// Get actual
		actualInput := big.NewInt(0)
		actualOutput := big.NewInt(0)

		if actual := liveVolumes[key]; actual != nil {
			actualInput = actual.GetInput().ToBigInt()
			actualOutput = actual.GetOutput().ToBigInt()
		}

		if expectedInput.Cmp(actualInput) != 0 {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
				fmt.Sprintf("input mismatch for %s/%s: expected %s, got %s",
					vk.Account, vk.Asset, expectedInput.String(), actualInput.String()),
				0, vk.LedgerName, vk.Account, vk.Asset))

			errorCount++
		}

		if expectedOutput.Cmp(actualOutput) != 0 {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
				fmt.Sprintf("output mismatch for %s/%s: expected %s, got %s",
					vk.Account, vk.Asset, expectedOutput.String(), actualOutput.String()),
				0, vk.LedgerName, vk.Account, vk.Asset))

			errorCount++
		}
	}

	return errorCount
}

// metaValueDisplay renders a metadata value with its type for check events, so
// a type-only divergence (bool false vs string "false") is visible in the
// message.
func metaValueDisplay(v *commonpb.MetadataValue) string {
	var kind string

	switch v.GetType().(type) {
	case *commonpb.MetadataValue_StringValue:
		kind = "string"
	case *commonpb.MetadataValue_IntValue:
		kind = "int"
	case *commonpb.MetadataValue_UintValue:
		kind = "uint"
	case *commonpb.MetadataValue_BoolValue:
		kind = "bool"
	case *commonpb.MetadataValue_DatetimeValue:
		kind = "datetime"
	case *commonpb.MetadataValue_NullValue:
		kind = "null"
	default:
		kind = "unset"
	}

	return fmt.Sprintf("%q (%s)", commonpb.MetadataValueToString(v), kind)
}

// compareMetadata compares replayed account metadata against the live rows.
// Replay entries encode SET (flag 0x00 + marshaled MetadataValue) or DELETED
// (flag 0x01). Values are compared as typed protos, not string renderings — the
// FSM stores the order's MetadataValue verbatim, so a live row whose type
// diverges from the log (bool false vs string "false") is a projection
// mismatch even when the renderings agree.
func (c *Checker) compareMetadata(ctx context.Context, reader dal.PebbleReader, replay *replayStore, callback func(*servicepb.CheckStoreEvent)) int {
	errorCount := 0

	// Collect live metadata
	liveMetadata := make(map[string]*commonpb.MetadataValue)

	liveIter, err := c.attrs.Metadata.NewStreamingIter(reader, nil)
	if err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
			fmt.Sprintf("failed to create live metadata iterator: %v", err), 0, "", "", ""))

		return 1
	}

	for liveIter.Next() {
		e := liveIter.Entry()
		liveMetadata[string(e.CanonicalKey)] = e.Value
	}

	if err := liveIter.Close(); err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
			fmt.Sprintf("closing live metadata iterator: %v", err), 0, "", "", ""))

		return 1
	}

	if err := liveIter.Err(); err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
			fmt.Sprintf("live metadata iterator error: %v", err), 0, "", "", ""))

		return 1
	}

	// Collect replay metadata state
	type replayMeta struct {
		deleted bool
		value   *commonpb.MetadataValue // only valid when !deleted
	}

	replayEntries := make(map[string]replayMeta)

	replayIter, err := replay.newPrefixIter(replayPrefixMetadata)
	if err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
			fmt.Sprintf("failed to create replay metadata iterator: %v", err), 0, "", "", ""))

		return 1
	}

	for replayIter.First(); replayIter.Valid(); replayIter.Next() {
		canonicalKey := replayIter.Key()[1:] // strip prefix byte

		valBytes, valErr := replayIter.ValueAndErr()
		if valErr != nil {
			_ = replayIter.Close()

			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
				fmt.Sprintf("reading replay metadata: %v", valErr), 0, "", "", ""))

			return 1
		}

		if len(valBytes) == 0 {
			continue
		}

		if valBytes[0] == metaFlagDeleted {
			replayEntries[string(canonicalKey)] = replayMeta{deleted: true}
		} else {
			mv := &commonpb.MetadataValue{}
			if err := mv.UnmarshalVT(valBytes[1:]); err != nil {
				_ = replayIter.Close()

				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
					fmt.Sprintf("unmarshaling replay metadata value: %v", err), 0, "", "", ""))

				return 1
			}

			replayEntries[string(canonicalKey)] = replayMeta{value: mv}
		}
	}

	if err := replayIter.Close(); err != nil {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
			fmt.Sprintf("closing replay metadata iterator: %v", err), 0, "", "", ""))

		return 1
	}

	// Collect all keys
	allKeys := make(map[string]struct{})
	for k := range liveMetadata {
		allKeys[k] = struct{}{}
	}

	for k := range replayEntries {
		allKeys[k] = struct{}{}
	}

	// Compare
	for key := range allKeys {
		if ctx.Err() != nil {
			return errorCount
		}

		var mk domain.MetadataKey

		if err := mk.Unmarshal([]byte(key)); err != nil {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
				fmt.Sprintf("unparseable metadata projection key %x: %v", key, err), 0, "", "", "")) // codespell:ignore unparseable

			errorCount++

			continue
		}

		// Compute expected value
		var expectedValue *commonpb.MetadataValue
		expectedExists := false

		if rm, hasReplay := replayEntries[key]; hasReplay && !rm.deleted {
			expectedValue = rm.value
			expectedExists = true
		}

		// Get actual
		actualValue, actualExists := liveMetadata[key]

		if expectedExists != actualExists {
			if expectedExists {
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
					fmt.Sprintf("metadata missing for %s/%s: expected %s",
						mk.Account, mk.Key, metaValueDisplay(expectedValue)),
					0, mk.LedgerName, mk.Account, ""))
			} else {
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
					fmt.Sprintf("unexpected metadata for %s/%s: got %s",
						mk.Account, mk.Key, metaValueDisplay(actualValue)),
					0, mk.LedgerName, mk.Account, ""))
			}

			errorCount++
		} else if expectedExists && !expectedValue.EqualVT(actualValue) {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
				fmt.Sprintf("metadata mismatch for %s/%s: expected %s, got %s",
					mk.Account, mk.Key, metaValueDisplay(expectedValue), metaValueDisplay(actualValue)),
				0, mk.LedgerName, mk.Account, ""))

			errorCount++
		}
	}

	return errorCount
}

// compareTransactions compares replayed transaction states against the live
// rows.
//
// Compared to compareVolumes / compareMetadata, this pass historically only
// iterated the replay set, so a transaction present in the live store
// without a matching log entry (fabricated state, corruption, FSM bug) went
// undetected. The fix in #347 widens allKeys to the union with live and
// instruments every abort path with an error event so that swallowed
// iterator/unmarshal failures cannot make the check look clean.
//
// compareUpdatedAt is false when the audit fold is incomplete: updated_at is
// then excluded on both sides because its expectation comes from the audit
// chain alone.
func (c *Checker) compareTransactions(ctx context.Context, reader dal.PebbleReader, replay *replayStore, compareUpdatedAt bool, callback func(*servicepb.CheckStoreEvent)) int {
	errorCount := 0

	emitErr := func(msg string) {
		callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH, msg, "", 0))
	}

	// Collect live transaction states up-front so that fabricated entries
	// (live without replay) are part of allKeys.
	liveTx := make(map[string]*commonpb.TransactionState)

	liveIter, err := c.attrs.Transaction.NewStreamingIter(reader, nil)
	if err != nil {
		emitErr(fmt.Sprintf("failed to create live transaction iterator: %v", err))

		return 1
	}

	for liveIter.Next() {
		e := liveIter.Entry()
		liveTx[string(e.CanonicalKey)] = e.Value
	}

	if err := liveIter.Close(); err != nil {
		emitErr(fmt.Sprintf("closing live transaction iterator: %v", err))

		return 1
	}

	if err := liveIter.Err(); err != nil {
		emitErr(fmt.Sprintf("live transaction iterator error: %v", err))

		return 1
	}

	// Collect replay transaction states.
	replayTx := make(map[string]*commonpb.TransactionState)

	replayIter, err := replay.newPrefixIter(replayPrefixTransaction)
	if err != nil {
		emitErr(fmt.Sprintf("failed to create replay transaction iterator: %v", err))

		return 1
	}

	for replayIter.First(); replayIter.Valid(); replayIter.Next() {
		canonicalKey := replayIter.Key()[1:]

		valBytes, valErr := replayIter.ValueAndErr()
		if valErr != nil {
			_ = replayIter.Close()
			emitErr(fmt.Sprintf("reading replay transaction value: %v", valErr))

			return 1
		}

		// Values are prefixed with txOpFinalized tag from the merger's Finish output.
		if len(valBytes) == 0 || valBytes[0] != txOpFinalized {
			_ = replayIter.Close()
			emitErr(fmt.Sprintf("malformed replay transaction tag at key %x", canonicalKey))

			return 1
		}

		state := &commonpb.TransactionState{}
		if err := state.UnmarshalVT(valBytes[1:]); err != nil {
			_ = replayIter.Close()
			emitErr(fmt.Sprintf("unmarshaling replay transaction at key %x: %v", canonicalKey, err))

			return 1
		}

		replayTx[string(canonicalKey)] = state
	}

	if err := replayIter.Close(); err != nil {
		emitErr(fmt.Sprintf("closing replay transaction iterator: %v", err))

		return 1
	}

	// Collect all keys to check: replay ∪ live.
	allKeys := make(map[string]struct{})
	for k := range replayTx {
		allKeys[k] = struct{}{}
	}

	for k := range liveTx {
		allKeys[k] = struct{}{}
	}

	for key := range allKeys {
		if ctx.Err() != nil {
			return errorCount
		}

		var tk domain.TransactionKey
		if err := tk.Unmarshal([]byte(key)); err != nil {
			emitErr(fmt.Sprintf("unparseable transaction projection key %x: %v", key, err)) // codespell:ignore unparseable

			errorCount++

			continue
		}

		// Expected: the replayed state. Stays nil when only the live store has
		// the entry (fabricated state).
		var expected *commonpb.TransactionState
		if rs, ok := replayTx[key]; ok {
			expected = rs
		}

		actualState := liveTx[key]

		if expected == nil {
			if actualState != nil {
				callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH,
					fmt.Sprintf("unexpected transaction in live store for tx %d (no matching log)", tk.ID),
					tk.LedgerName, tk.ID))

				errorCount++
			}

			continue
		}

		if actualState == nil {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH,
				fmt.Sprintf("transaction state missing for tx %d", tk.ID),
				tk.LedgerName, tk.ID))

			errorCount++

			continue
		}

		// Normalize empty metadata map to nil so that proto.Equal does not
		// treat nil vs empty map as a mismatch.
		// todo: this should be handled at source
		normalizeTransactionState(expected)
		normalizeTransactionState(actualState)
		if !compareUpdatedAt {
			expected.UpdatedAt, actualState.UpdatedAt = nil, nil
		}

		if !proto.Equal(expected, actualState) {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH,
				fmt.Sprintf("transaction state mismatch for tx %d: expected %s, got %s",
					tk.ID, expected.String(), actualState.String()),
				tk.LedgerName, tk.ID))

			errorCount++
		}
	}

	return errorCount
}

func compareTransactionPostCommitVolumes(
	ledgerName string,
	seq uint64,
	data *commonpb.LedgerLogPayload,
	replay *replayStore,
	callback func(*servicepb.CheckStoreEvent),
) error {
	var tx *commonpb.Transaction

	switch p := data.GetPayload().(type) {
	case *commonpb.LedgerLogPayload_CreatedTransaction:
		tx = p.CreatedTransaction.GetTransaction()
	case *commonpb.LedgerLogPayload_RevertedTransaction:
		tx = p.RevertedTransaction.GetRevertTransaction()
	default:
		return nil
	}

	if tx == nil {
		return nil
	}

	type tupleKey struct{ account, asset, color string }

	emit := func(account, asset, color, msg string) {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
			fmt.Sprintf("tx %d: post-commit volume %s for %s/%s/color=%q", tx.GetId(), msg, account, asset, color),
			seq, ledgerName, account, asset))
	}

	// Index the stored snapshot, flagging duplicate rows for the same tuple.
	storedByTuple := make(map[tupleKey]*commonpb.Volumes)

	for account, byAssets := range tx.GetPostCommitVolumes().GetVolumesByAccount() {
		for _, entry := range byAssets.GetVolumes() {
			k := tupleKey{account: account, asset: entry.GetAsset(), color: entry.GetColor()}
			if _, dup := storedByTuple[k]; dup {
				emit(k.account, k.asset, k.color, "has a duplicate row")

				continue
			}

			storedByTuple[k] = entry.GetVolumes()
		}
	}

	// Every touched tuple must be present and equal to the replayed volume.
	expected := make(map[tupleKey]struct{})

	for _, posting := range tx.GetPostings() {
		for _, account := range []string{posting.GetSource(), posting.GetDestination()} {
			k := tupleKey{account: account, asset: posting.GetAsset(), color: posting.GetColor()}
			if _, seen := expected[k]; seen {
				continue
			}

			expected[k] = struct{}{}

			keyBytes := domain.NewVolumeKey(ledgerName, account, posting.GetAsset(), posting.GetColor()).Bytes()

			pair, err := replay.GetVolume(keyBytes)
			if err != nil {
				return fmt.Errorf("reading replay volume for post-commit check tx %d: %w", tx.GetId(), err)
			}

			// Expected = the replayed cumulative volume. A missing replay
			// entry is the zero volume, matching the FSM's readVolumeOrZero
			// when it built the snapshot.
			wantInput := big.NewInt(0)
			wantOutput := big.NewInt(0)

			if pair != nil {
				wantInput.Add(wantInput, pair.GetInput().ToBigInt())
				wantOutput.Add(wantOutput, pair.GetOutput().ToBigInt())
			}

			stored, ok := storedByTuple[k]
			if !ok {
				emit(k.account, k.asset, k.color, "is missing")

				continue
			}
			if stored == nil {
				emit(k.account, k.asset, k.color, "has invalid amounts (volumes are missing)")

				continue
			}
			if err := stored.Validate(); err != nil {
				emit(k.account, k.asset, k.color, fmt.Sprintf("has invalid amounts (%v)", err))

				continue
			}

			// Validate() has already confirmed input and output are present and
			// canonical, so ToBigInt() cannot fail here.
			gotInput, _ := stored.GetInput().ToBigInt()
			gotOutput, _ := stored.GetOutput().ToBigInt()
			if gotInput.Cmp(wantInput) != 0 || gotOutput.Cmp(wantOutput) != 0 {
				emit(k.account, k.asset, k.color,
					fmt.Sprintf("mismatch: stored(input=%s output=%s) != expected(input=%s output=%s)",
						gotInput, gotOutput, wantInput, wantOutput))
			}
		}
	}

	// Any stored row not touched by the postings is an extra tuple.
	for k := range storedByTuple {
		if _, ok := expected[k]; !ok {
			emit(k.account, k.asset, k.color, "is unexpected (not touched by the transaction)")
		}
	}

	return nil
}

// chainVerifierFolds groups the coverage verifiers verifyAuditHashChain folds
// into. They are one parameter and one truncation call rather than three
// because they share a single suppression contract: a chain break leaves every
// one of their expectations a prefix of the real history, so a break must
// suppress all of them or none. Threading them separately made that contract a
// convention maintained by hand at each early exit, where adding a fourth exit
// — or a fourth verifier — silently leaves one fold comparing a partial
// expectation against a whole store, reporting false findings after an
// already-reported break rather than staying quiet.
type chainVerifierFolds struct {
	// signing re-derives the signing key/config expectation from chain-bound
	// signing orders (invariant #8). Never seeded from the live projection.
	signing        *signingVerifier
	ledgerMetadata *ledgerMetadataVerifier
	ledgerPolicy   *ledgerPolicyVerifier
	// bounds re-derives the highest log sequence the chain accounts for, from
	// the chain-verified AuditSuccess ranges. Compared against the stored Log
	// keys after the log loop — see logBoundsVerifier for the premise and for
	// why a deleted tail is invisible to every other pass.
	bounds *logBoundsVerifier
}

func newChainVerifierFolds() chainVerifierFolds {
	return chainVerifierFolds{
		signing:        newSigningVerifier(),
		ledgerMetadata: newLedgerMetadataVerifier(),
		ledgerPolicy:   &ledgerPolicyVerifier{},
		bounds:         newLogBoundsVerifier(),
	}
}

// markLiveTruncated records on every fold that the live audit walk stopped
// short of the end of the range. Called from each non-error early exit in
// verifyAuditHashChain.
func (f chainVerifierFolds) markLiveTruncated() {
	f.signing.markLiveTruncated()
	f.ledgerMetadata.liveTruncated = true
	f.ledgerPolicy.liveTruncated = true
	f.bounds.markLiveTruncated()
}

// auditBoundaryExpectation distinguishes a complete empty store from a
// truncated replay. Its source is the same isolated canonical replay and
// completeness guard as the ledger-policy expectation.
type auditBoundaryExpectation struct {
	complete bool
	ledgers  map[string]*raftcmdpb.LedgerBoundaries
}

type auditVerification struct {
	boundaries auditBoundaryExpectation
	skips      *skipVerifier
	logs       map[uint64]*commonpb.Log
	// Log rows carry no date. Bucket index creation identity comes from the
	// chain-verified audit entry that produced the corresponding log.
	bucketIndexCreatedAt map[uint64]*commonpb.Timestamp
	// transactionUpdatedAt is the updated_at each log's chain-bound order
	// stamps on the existing transaction it changes, keyed by log sequence.
	transactionUpdatedAt map[uint64]*commonpb.Timestamp
}

// verifyAuditHashChain iterates all audit entries, recomputes each hash
// from the stored orders, and verifies the chain from genesis. Reports
// CHECK_STORE_ERROR_TYPE_HASH_MISMATCH on the first mismatch.
//
// The skip verifier records audit-chain mutations: per-ledger
// references, reverted tx-ids, metadata / account-type timelines, nextTxID
// counters, and ledgerCreationSeen. It is built from chain-bound
// `serialized_order` so a tampered LedgerLog projection cannot forge a
// "prior claim" for a fake skip.
//
// signing collects the signing orders of every chain-verified entry the same
// way. The comparison against the stored keys / config runs at the Check()
// call site.
//
// The result retains the per-log-seq skippable_reasons whitelist +
// reason correlator re-derived from the chain-bound Orders, consumed by
// verifySkippedOrder.
//
// The LedgerLog projection is not hash-chain bound, so without these
// checks a tampered skip log could let a fabricated outcome slip past
// Check().
func (c *Checker) verifyAuditHashChain(
	ctx context.Context,
	reader dal.PebbleReader,
	auditKey string,
	skips *skipVerifier,
	folds chainVerifierFolds,
	callback func(*servicepb.CheckStoreEvent),
) (*auditVerification, error) {
	auditCursor, err := query.ReadAuditEntries(ctx, reader, nil)
	if err != nil {
		return nil, fmt.Errorf("reading audit entries: %w", err)
	}

	defer func() { _ = auditCursor.Close() }()
	auditLogs := query.NewAuditLogReader(reader)
	defer func() { _ = auditLogs.Close() }()

	replayer, err := state.NewAuditReplayer(c.logger, auditKey)
	if err != nil {
		return nil, fmt.Errorf("creating audit-derived replay: %w", err)
	}
	defer func() { _ = replayer.Close() }()

	var (
		lastHash   []byte
		hashBuf    []byte
		checked    uint64
		generators = make(map[uint32]processing.HashGenerator, 2)
		// Frozen idempotency outcomes the projection should hold, re-derived
		// from each verified audit entry and compared to SubIdempKeys below.
		expectedIdem = make(map[idemExpectedKey]expectedIdempotency)
		expectedLogs = make(map[uint64]*commonpb.Log)
		// hasVerifiedRange records whether the audit range is usable for the
		// idempotency comparison. An empty audit history is a complete,
		// verified range too: it legitimately has no expected outcomes, so
		// every stored outcome is fabricated and must be reported.
		hasVerifiedRange = true
	)
	result := &auditVerification{
		skips: skips, logs: expectedLogs,
		bucketIndexCreatedAt: make(map[uint64]*commonpb.Timestamp),
		transactionUpdatedAt: make(map[uint64]*commonpb.Timestamp),
	}

	for {
		entry, err := auditCursor.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}

			// Real iterator/unmarshal failure: surface it. A silent break
			// here would let a corrupted audit entry partially-verify the
			// hash chain and report "no mismatch" even though entries
			// past the failure point were never checked.
			return nil, fmt.Errorf("reading audit entry for hash chain verification: %w", err)
		}

		hasVerifiedRange = true

		// `items` on the stored AuditEntry value is reserved for
		// GetAuditEntry response shaping — the apply path forces it
		// nil. A non-empty list here is a tampering attempt: items
		// smuggled into the entry value would be returned by
		// ListAuditEntries / GetAuditEntry without being bound by the
		// chain (the chain hashes the items from their own keys, not
		// this list). Flag and stop.
		if len(entry.GetItems()) > 0 {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH,
				fmt.Sprintf("audit entry %d carries %d embedded items in its persisted value; entry.items must be nil on disk",
					entry.GetSequence(), len(entry.GetItems())),
				logSequenceFromAuditEntry(entry), "", "", "",
			))

			// Check() keeps running after a chain break to surface
			// other projection errors.
			//
			// The coverage folds stop here with the rest of the walk, leaving
			// each expectation a prefix of the real history. Unlike the maps
			// above — which are consulted per log sequence, so an absent
			// entry simply yields no expectation — each fold compares whole
			// SETS or a single derived bound, and a prefix reports every later
			// signing registration as injected, every later revocation as a
			// lost row, and every log above the break as unaudited. Mark them
			// incomplete so they report the gap instead of those false
			// positives.
			folds.markLiveTruncated()

			return result, nil
		}

		// Read the audit items for this entry, then rebuild the canonical
		// per-item bytes that fed the hash chain at apply time. Combined
		// with the rebuilt header payload (which binds every other
		// AuditEntry field via state.BuildHashedHeaderPayload), the hash
		// pre-image is reconstructed from the stored fields — no proto
		// re-marshalling, immune to vtprotobuf and Order schema drift.
		items, itemsErr := query.ReadAuditItems(ctx, reader, entry.GetSequence())
		if itemsErr != nil {
			return nil, fmt.Errorf("reading audit items for sequence %d: %w", entry.GetSequence(), itemsErr)
		}

		headerPayload, headerErr := state.BuildHashedHeaderPayload(entry)
		if headerErr == nil && entry.GetFailure() != nil {
			failure := entry.GetFailure()
			_, headerErr = domain.FailureFactsFromDetails(failure.GetDetails())
		}
		if headerErr != nil {
			// A persisted entry that fails to rebuild its own header
			// is either tampered (e.g. outcome wiped) or pre-dated a
			// schema change. Either way the chain is unreproducible
			// from here, so emit a mismatch and stop.
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH,
				fmt.Sprintf("audit entry %d cannot be re-hashed: %v", entry.GetSequence(), headerErr),
				logSequenceFromAuditEntry(entry), "", "", "",
			))

			// Check() keeps running after a chain break to surface
			// other projection errors.
			//
			// The coverage folds stop here with the rest of the walk, leaving
			// each expectation a prefix of the real history. Unlike the maps
			// above — which are consulted per log sequence, so an absent
			// entry simply yields no expectation — each fold compares whole
			// SETS or a single derived bound, and a prefix reports every later
			// signing registration as injected, every later revocation as a
			// lost row, and every log above the break as unaudited. Mark them
			// incomplete so they report the gap instead of those false
			// positives.
			folds.markLiveTruncated()

			return result, nil
		}

		hashSlices := make([][]byte, 0, 1+len(items))
		hashSlices = append(hashSlices, headerPayload)

		for _, item := range items {
			hashSlices = append(hashSlices, state.BuildPerItemPayload(item))
		}

		// Recompute the hash using a generator matching the entry's stored
		// algorithm version. Lazily cached per version (~2 entries max).
		version := entry.GetHashVersion()

		gen, ok := generators[version]
		if !ok {
			gen = processing.NewHashGenerator(commonpb.HashAlgorithm(version), auditKey) // #nosec G115 -- The audit version selects a HashAlgorithm enum; preserve released replay behavior.
			generators[version] = gen
		}

		var computed []byte
		hashBuf, computed = gen.Compute(hashBuf, lastHash, hashSlices)

		if !bytes.Equal(computed, entry.GetHash()) {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH,
				fmt.Sprintf("audit hash chain broken at sequence %d: stored=%x computed=%x",
					entry.GetSequence(), entry.GetHash(), computed),
				logSequenceFromAuditEntry(entry), "", "", "",
			))

			// Check() keeps running after a chain break to surface
			// other projection errors.
			//
			// The coverage folds stop here with the rest of the walk, leaving
			// each expectation a prefix of the real history. Unlike the maps
			// above — which are consulted per log sequence, so an absent
			// entry simply yields no expectation — each fold compares whole
			// SETS or a single derived bound, and a prefix reports every later
			// signing registration as injected, every later revocation as a
			// lost row, and every log above the break as unaudited. Mark them
			// incomplete so they report the gap instead of those false
			// positives.
			folds.markLiveTruncated()

			return result, nil
		}

		// The authenticated header still establishes the log bound if a
		// projection row is missing. The log walk reports missing rows
		// against that bound. Report integrity failures without truncating it.
		// Operational read errors leave the verification incomplete.
		success := entry.GetSuccess()
		first, last := success.GetMinLogSequence(), success.GetMaxLogSequence()
		if (first == 0 && last == 0) || (first != 0 && first <= last) {
			var missing *query.MissingAuditLogError
			if err := auditLogs.Verify(ctx, entry); err != nil && !errors.As(err, &missing) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if !errors.Is(err, query.ErrAuditLogIntegrity) {
					return nil, fmt.Errorf("verifying committed effects for audit entry %d: %w", entry.GetSequence(), err)
				}
				callback(errorEvent(
					servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH,
					fmt.Sprintf("audit entry %d: %v", entry.GetSequence(), err),
					logSequenceFromAuditEntry(entry), "", "", "",
				))
			}
		}

		lastHash = entry.GetHash()
		checked++

		if attributionErr := attribution.Validate(entry.GetCallerSnapshot()); attributionErr != nil {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH,
				fmt.Sprintf("audit entry %d has invalid caller attribution: %v", entry.GetSequence(), attributionErr),
				logSequenceFromAuditEntry(entry), "", "", "",
			))
			folds.markLiveTruncated()

			continue
		}

		// Now that the entry is chain-verified, re-derive the idempotency
		// outcome a keyed proposal would have frozen under it. items carries
		// the serialized orders, reused to recompute the proposal hash.
		if key := entry.GetIdempotency().GetKey(); key != "" {
			if exp, ok := expectedIdempotencyOutcome(entry, items); ok {
				expectedIdem[idemExpectedKey{
					keyHash:   state.HashIdempotencyKey(key),
					createdAt: entry.GetTimestamp().GetData(),
				}] = exp
			}
		}

		// Derive the skip whitelist and replay state from chain-verified orders.
		if success := entry.GetSuccess(); success != nil {
			// Widen the expected log bound with this entry's fresh-log range,
			// before anything below can fail: the range is a property of the
			// entry the hash just verified. `items` goes with it — the range is
			// a claim about which logs the orders produced, and the items are
			// the only evidence of that claim the hash also covers.
			folds.bounds.observeSuccess(entry, items)

			// The decoded orders come back so the signing fold below reuses them
			// instead of unmarshalling the whole live audit range a second time.
			// Parallel to `items` by index; nil where the bytes did not decode.
			decoded, err := skips.observeAuditItems(items, success.GetMinLogSequence(), success.GetMaxLogSequence())
			if err != nil {
				return result, fmt.Errorf("rebuild chain-bound state: %w", err)
			}

			_, replaySound := folds.bounds.auditedBound()
			orders := make([]*raftcmdpb.Order, len(decoded))
			for i, order := range decoded {
				if order == nil || order.Type == nil {
					callback(errorEvent(
						servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH,
						fmt.Sprintf("audit entry %d item %d has no decodable order type; final ledger policy and boundary verification is incomplete", entry.GetSequence(), items[i].GetOrderIndex()),
						items[i].GetLogSequence(), "", "", "",
					))
					replaySound = false

					break
				}
				orders[i] = order
			}
			if replaySound {
				logs, replayErr := replayer.Replay(entry.GetTimestamp(), orders)
				if replayErr != nil {
					return nil, fmt.Errorf("replaying chain-verified audit entry %d: %w", entry.GetSequence(), replayErr)
				}
				skips.reconcileReplay(items, orders, logs)
				for _, log := range logs {
					if _, duplicate := expectedLogs[log.GetSequence()]; duplicate {
						return nil, fmt.Errorf("invariant: audit replay produced duplicate log sequence %d", log.GetSequence())
					}
					expectedLogs[log.GetSequence()] = log
					if log.GetPayload().GetCreateBucketIndex() != nil {
						result.bucketIndexCreatedAt[log.GetSequence()] = entry.GetTimestamp()
					}
				}
			} else {
				// An incomplete replay cannot substantiate final ledger policy.
				folds.ledgerPolicy.liveTruncated = true
				skips.markUnreplayedMetadata(items, decoded)
			}

			collectTransactionUpdatedAt(items, decoded, success, entry.GetTimestamp(), result.transactionUpdatedAt)

			// Fold orders that produced logs within the entry's verified range.
			// The range check above reports invalid item positions; this guard
			// keeps an invalid item from contaminating the comparison.
			for i, item := range items {
				logSeq := item.GetLogSequence()
				if logSeq == 0 {
					continue
				}

				if logSeq < success.GetMinLogSequence() || logSeq > success.GetMaxLogSequence() {
					continue
				}

				order := decoded[i]
				if order == nil {
					// Chain-bound bytes whose entry hash already verified, so a decode
					// failure is impossible by design (invariant #7): fail loudly.
					// collectExpectedSkippable left this element nil for exactly that
					// reason and soft-skipped it, which is right for a whitelist that
					// simply gains no entry; the signing fold cannot skip it, because a
					// dropped order silently changes the expected key set.
					return nil, fmt.Errorf("invariant: decoding chain-verified order from audit item at log %d",
						logSeq)
				}

				folds.signing.applyOrder(order)
				folds.ledgerMetadata.applyOrder(order)
			}
		}
	}

	if checked > 0 {
		c.logger.Infof("Audit hash chain verified: %d entries checked", checked)
	}

	if !folds.ledgerPolicy.liveTruncated {
		infos, err := replayer.LedgerInfos()
		if err != nil {
			return nil, fmt.Errorf("reading audit-derived ledger policies: %w", err)
		}
		folds.ledgerPolicy.expected = infos
		boundaries, err := replayer.LedgerBoundaries()
		if err != nil {
			return nil, fmt.Errorf("reading audit-derived ledger boundaries: %w", err)
		}
		result.boundaries = auditBoundaryExpectation{complete: true, ledgers: boundaries}
	}

	if err := c.compareIdempotencyOutcomes(reader, expectedIdem, hasVerifiedRange, callback); err != nil {
		return nil, err
	}

	return result, nil
}

// collectTransactionUpdatedAt records, for each fresh log,
// the updated_at its order stamps on the existing transaction it changes: the
// proposal date for a native order and the source v2 log date for a mirror
// ingest.
func collectTransactionUpdatedAt(items []*auditpb.AuditItem, decoded []*raftcmdpb.Order, success *auditpb.AuditSuccess, proposalDate *commonpb.Timestamp, out map[uint64]*commonpb.Timestamp) {
	for i, item := range items {
		logSeq := item.GetLogSequence()
		if logSeq == 0 || logSeq < success.GetMinLogSequence() || logSeq > success.GetMaxLogSequence() {
			continue
		}

		if !capabilities.UpdatesExistingTransaction(decoded[i]) {
			continue
		}

		if mirror := decoded[i].GetLedgerScoped().GetMirrorIngest(); mirror != nil {
			out[logSeq] = mirror.GetEntry().GetDate()
		} else {
			out[logSeq] = proposalDate
		}
	}
}

// idemExpectedKey identifies the frozen idempotency entry an audit outcome
// should have produced. created_at equals the freezing audit entry's timestamp,
// so it pins a stored entry to exactly one outcome even when a key is re-frozen
// after a prior outcome expired.
type idemExpectedKey struct {
	keyHash   attributes.U128
	createdAt uint64
}

// expectedIdempotency is the SubIdempKeys value re-derived from a hash-chained
// audit outcome.
type expectedIdempotency struct {
	proposalHash []byte
	expiresAt    uint64
	failure      bool
	reason       commonpb.ErrorReason
	code         string
	facts        map[string]string
	firstLog     uint64
	logCount     uint32
}

// expectedIdempotencyOutcome re-derives the frozen idempotency value a keyed
// proposal would have written, from its audit entry + items, as the comparison
// target for the stored SubIdempKeys projection. ok is false when the proposal
// froze nothing under its key: an all-replay success (no log produced) or a
// non-freezable failure (retryable/internal) — neither writes SubIdempKeys. The
// derivation itself lives in state.IdempotencyValueFromAudit, shared with the
// backup restore path so the two never diverge.
func expectedIdempotencyOutcome(entry *auditpb.AuditEntry, items []*auditpb.AuditItem) (expectedIdempotency, bool) {
	value, ok := state.IdempotencyValueFromAudit(entry, items)
	if !ok {
		return expectedIdempotency{}, false
	}

	exp := expectedIdempotency{
		proposalHash: value.GetHash(),
		expiresAt:    value.GetExpiresAt(),
		firstLog:     value.GetFirstLogSequence(),
		logCount:     value.GetLogCount(),
	}

	if f := value.GetFailure(); f != nil {
		exp.failure = true
		exp.reason = f.GetReason()
		exp.code = f.GetCode()
		exp.facts = f.GetFacts()
	}

	return exp, true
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
	expected map[idemExpectedKey]expectedIdempotency,
	hasVerifiedRange bool,
	callback func(*servicepb.CheckStoreEvent),
) error {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: dal.DefaultBucketKey(dal.BucketZoneIdempotency, dal.SubIdempKeys),
		UpperBound: dal.DefaultBucketKey(dal.BucketZoneIdempotency, dal.SubIdempKeys+1),
	})
	if err != nil {
		return fmt.Errorf("scanning idempotency keys: %w", err)
	}

	defer func() { _ = iter.Close() }()

	for iter.First(); iter.Valid(); iter.Next() {
		key := dal.StripBucketPrefix(iter.Key())
		if len(key) != 2+16 {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_IDEMPOTENCY_MISMATCH,
				fmt.Sprintf("malformed frozen idempotency key %x: expected %d bytes, got %d", key, 2+16, len(key)),
				0, "", "", "",
			))

			continue
		}

		var stored commonpb.IdempotencyKeyValue
		if err := stored.UnmarshalVT(iter.Value()); err != nil {
			return fmt.Errorf("unmarshalling idempotency value: %w", err)
		}

		exp, ok := expected[idemExpectedKey{
			keyHash:   attributes.U128FromBytes(key[2:18]),
			createdAt: stored.GetCreatedAt(),
		}]
		if !ok {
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

	return nil
}

// idempotencyMismatch returns a human-readable reason the stored frozen outcome
// diverges from the audit-derived expectation, or "" when they agree.
func idempotencyMismatch(stored *commonpb.IdempotencyKeyValue, exp expectedIdempotency) string {
	if !bytes.Equal(stored.GetHash(), exp.proposalHash) {
		return fmt.Sprintf("proposal hash %x does not match audit-derived %x", stored.GetHash(), exp.proposalHash)
	}

	if stored.GetExpiresAt() != exp.expiresAt {
		return fmt.Sprintf("expires_at %d does not match audit-derived %d", stored.GetExpiresAt(), exp.expiresAt)
	}

	if exp.failure {
		f := stored.GetFailure()
		if f != nil {
			if _, err := domain.FailureFactsFromDetails(f.GetDetails()); err != nil {
				return fmt.Sprintf("stored invalid typed failure details: %v", err)
			}
		}
		switch {
		case f == nil:
			return "stored a success outcome where the audit recorded a failure"
		case f.GetReason() != exp.reason:
			return fmt.Sprintf("failure reason %s does not match audit %s", f.GetReason(), exp.reason)
		case f.GetCode() != exp.code:
			return "failure code does not match the audit"
		case !metadataEqual(f.GetFacts(), exp.facts):
			return "failure facts do not match the audit"
		default:
			return ""
		}
	}

	switch {
	case stored.GetFailure() != nil:
		return "stored a failure outcome where the audit recorded a success"
	case stored.GetFirstLogSequence() != exp.firstLog || stored.GetLogCount() != exp.logCount:
		return fmt.Sprintf("log range (first=%d count=%d) does not match audit (first=%d count=%d)",
			stored.GetFirstLogSequence(), stored.GetLogCount(), exp.firstLog, exp.logCount)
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

// logSequenceFromAuditEntry extracts a representative log sequence from an
// audit entry for error reporting. Returns 0 for failure entries.
func logSequenceFromAuditEntry(entry *auditpb.AuditEntry) uint64 {
	if success := entry.GetSuccess(); success != nil {
		return success.GetMinLogSequence()
	}

	return 0
}

func errorEvent(errorType servicepb.CheckStoreErrorType, message string, logSequence uint64, ledger, account, asset string) *servicepb.CheckStoreEvent {
	return &servicepb.CheckStoreEvent{
		Type: &servicepb.CheckStoreEvent_Error{
			Error: &servicepb.CheckStoreError{
				ErrorType:   errorType,
				Message:     message,
				LogSequence: logSequence,
				Ledger:      ledger,
				Account:     account,
				Asset:       asset,
			},
		},
	}
}

func errorEventWithTx(errorType servicepb.CheckStoreErrorType, message, ledger string, txID uint64) *servicepb.CheckStoreEvent {
	return &servicepb.CheckStoreEvent{
		Type: &servicepb.CheckStoreEvent_Error{
			Error: &servicepb.CheckStoreError{
				ErrorType:     errorType,
				Message:       message,
				Ledger:        ledger,
				TransactionId: txID,
			},
		},
	}
}

// compareReversions verifies the persisted reversion bitsets
// (BucketZonePerLedger/SubPLReversions) — the projection the FSM's already-reverted
// gate reads — against the reverted-transaction set derived from the audit's
// replayed RevertedTransaction logs. That derivation is complete over the
// whole history, so the comparison is exact equality both ways: a bit the audit
// set but the store lost re-admits a double revert (double refund) past the
// gate, and a stored bit the audit never set silently blocks a legitimate
// revert.
//
// The comparison is driven purely by audit-derived state (knownLedgers,
// derived): no persisted marker, being itself an unverified projection, may
// exempt an audit-live ledger from the
// check. Stored rows for ledgers the audit does not know as live are flagged
// too: DeleteLedger deletes the rows at apply time on both the live path and
// the replay, so nothing legitimately lingers. Rows that fail to decode are
// reported rather than silently narrowing the comparison.
func (c *Checker) compareReversions(reader dal.PebbleReader, derived map[string]*bitset.Bitset, knownLedgers map[string]struct{}, callback func(*servicepb.CheckStoreEvent)) error {
	stored, malformed, err := query.ReadReversions(reader)
	if err != nil {
		return fmt.Errorf("reading stored reversion bitsets: %w", err)
	}

	for _, m := range malformed {
		callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
			fmt.Sprintf("malformed reversion row at key %x: %s", m.Key, m.Reason), "", 0))
	}

	for name := range stored {
		if _, live := knownLedgers[name]; !live {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
				fmt.Sprintf("stored reversion rows for non-live ledger %q: DeleteLedger removes them at apply, so they are unaudited leftovers", name),
				name, 0))
		}
	}

	for name := range knownLedgers {
		var derivedWords, storedWords []uint64
		if bs := derived[name]; bs != nil {
			derivedWords = bs.Words()
		}

		if bs := stored[name]; bs != nil {
			storedWords = bs.Words()
		}

		words := max(len(derivedWords), len(storedWords))
		for i := range words {
			var d, s uint64
			if i < len(derivedWords) {
				d = derivedWords[i]
			}

			if i < len(storedWords) {
				s = storedWords[i]
			}

			for diff := d ^ s; diff != 0; diff &= diff - 1 {
				bit := bits.TrailingZeros64(diff)
				txID := uint64(i)*64 + uint64(bit) // #nosec G115 -- Both values are nonnegative indexes within a slice of bitset words.

				if d&(1<<bit) != 0 {
					callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
						fmt.Sprintf("reversion bit missing for tx %d in ledger %q: the audit reverts it but the stored bitset does not — the already-reverted gate would re-admit a double revert", txID, name),
						name, txID))
				} else {
					callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
						fmt.Sprintf("unaudited reversion bit for tx %d in ledger %q: the stored bitset marks it reverted but no audit-backed revert exists", txID, name),
						name, txID))
				}
			}
		}
	}

	return nil
}

// checkReversionInvariants tracks transaction IDs and validates reversion invariants
// during log replay.
func checkReversionInvariants(
	ledgerName string,
	seq uint64,
	payload *commonpb.LedgerLogPayload,
	knownTxIDs map[string]*bitset.Bitset,
	revertedTxIDs map[string]*bitset.Bitset,
	callback func(*servicepb.CheckStoreEvent),
) {
	switch p := payload.GetPayload().(type) {
	case *commonpb.LedgerLogPayload_CreatedTransaction:
		if p.CreatedTransaction != nil && p.CreatedTransaction.GetTransaction() != nil {
			trackTxID(knownTxIDs, ledgerName, p.CreatedTransaction.GetTransaction().GetId())
		}

	case *commonpb.LedgerLogPayload_RevertedTransaction:
		if p.RevertedTransaction == nil {
			return
		}

		revertedID := p.RevertedTransaction.GetRevertedTransactionId()

		// Check that the target transaction exists
		bs := knownTxIDs[ledgerName]
		if bs == nil || !bs.Test(revertedID) {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
				fmt.Sprintf("log %d reverts non-existent transaction %d in ledger %q", seq, revertedID, ledgerName),
				ledgerName, revertedID))
		}

		// Check that the transaction is not already reverted
		rbs := revertedTxIDs[ledgerName]
		if rbs != nil && rbs.Test(revertedID) {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
				fmt.Sprintf("log %d double-reverts transaction %d in ledger %q", seq, revertedID, ledgerName),
				ledgerName, revertedID))
		}

		// Mark the transaction as reverted
		trackTxID(revertedTxIDs, ledgerName, revertedID)

		// Track the revert transaction's own ID
		if p.RevertedTransaction.GetRevertTransaction() != nil {
			trackTxID(knownTxIDs, ledgerName, p.RevertedTransaction.GetRevertTransaction().GetId())
		}
	}
}

// normalizeTransactionState replaces an empty metadata map with nil so that
// proto.Equal treats both representations as equivalent.
func normalizeTransactionState(s *commonpb.TransactionState) {
	if s.GetMetadata() != nil && len(s.GetMetadata()) == 0 {
		s.Metadata = nil
	}
}

func trackTxID(m map[string]*bitset.Bitset, ledgerName string, txID uint64) {
	bs := m[ledgerName]
	if bs == nil {
		bs = &bitset.Bitset{}
		m[ledgerName] = bs
	}

	bs.Set(txID)
}

// compareBoundaries verifies each ledger's stored LedgerBoundaries against the
// checker's re-derivation. Only the id fields (NextTransactionId, NextLogId)
// are verified here — they come from the completed canonical replay of
// chain-verified successful orders; the mirror high-water
// (last_mirror_v2_log_id) is verified separately by compareMirrorV2LogID. The
// per-ledger usage counters (PostingCount, RevertCount,
// NumscriptExecutionCount, VolumeCount, MetadataCount, ReferenceCount) no
// longer live on LedgerBoundaries — they moved to the usagestore peer
// secondary store and are out of main-store checker scope by construction
// (their integrity is a peer-store rebuild-health concern, not invariant #8).
func (c *Checker) compareBoundaries(ctx context.Context, reader dal.PebbleReader, expected map[string]*raftcmdpb.LedgerBoundaries, callback func(*servicepb.CheckStoreEvent)) error {
	stored := make(map[string]*raftcmdpb.LedgerBoundaries)

	iter, err := c.attrs.Boundary.NewStreamingIter(reader, nil)
	if err != nil {
		return fmt.Errorf("creating boundary iter: %w", err)
	}

	for iter.Next() {
		entry := iter.Entry()

		var lk domain.LedgerKey
		if err := lk.Unmarshal(entry.CanonicalKey); err != nil {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_BOUNDARY_MISMATCH,
				fmt.Sprintf("stored boundary row has unparsable key %x: %v", entry.CanonicalKey, err), 0, "", "", ""))

			continue
		}

		stored[lk.Name] = entry.Value
	}

	if err := iter.Close(); err != nil {
		return fmt.Errorf("closing boundary iter: %w", err)
	}

	if err := iter.Err(); err != nil {
		return fmt.Errorf("boundary iter error: %w", err)
	}

	for name, exp := range expected {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		st, ok := stored[name]
		if !ok {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_BOUNDARY_MISMATCH,
				fmt.Sprintf("ledger %q has no stored boundaries (expected nextTransactionId=%d nextLogId=%d)",
					name, exp.GetNextTransactionId(), exp.GetNextLogId()), 0, name, "", ""))

			continue
		}

		fields := []struct {
			field    string
			expected uint64
			stored   uint64
		}{
			{"nextTransactionId", exp.GetNextTransactionId(), st.GetNextTransactionId()},
			{"nextLogId", exp.GetNextLogId(), st.GetNextLogId()},
		}

		for _, f := range fields {
			if f.expected != f.stored {
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_BOUNDARY_MISMATCH,
					fmt.Sprintf("ledger %q boundary field %s mismatch: stored %d, expected %d",
						name, f.field, f.stored, f.expected), 0, name, "", ""))
			}
		}
	}

	// A stored boundary row with no audit-derived expectation belongs to a
	// ledger the audit deleted (the live apply drops the row at delete time)
	// or never created.
	for name := range stored {
		if _, ok := expected[name]; !ok {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_BOUNDARY_MISMATCH,
				fmt.Sprintf("stored boundaries for ledger %q have no audit-derived expectation (ledger deleted or never created)", name),
				0, name, "", ""))
		}
	}

	return nil
}

// compareReferences verifies the stored reference→txID uniqueness index
// (SubAttrReference) against the references re-derived from the replayed
// CreatedTransaction / RevertedTransaction logs. Expected rows for ledgers
// outside the audit-derived live set are skipped — the replay store keeps a
// deleted ledger's claims, but DeleteLedger removes the stored rows at apply.
// A STORED row for a non-live ledger is flagged for the same reason: nothing
// legitimately lingers past the same-apply purge.
func (c *Checker) compareReferences(ctx context.Context, reader dal.PebbleReader, replay *replayStore, knownLedgers map[string]struct{}, callback func(*servicepb.CheckStoreEvent)) error {
	parseKey := func(canonicalKey []byte) (domain.TransactionReferenceKey, bool) {
		var rk domain.TransactionReferenceKey
		if err := rk.Unmarshal(canonicalKey); err != nil {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
				fmt.Sprintf("reference row has unparsable key %x: %v", canonicalKey, err), 0, "", "", ""))

			return rk, false
		}

		return rk, true
	}

	// expected = the replayed reference set.
	expected := make(map[string]uint64)

	replayIter, err := replay.newPrefixIter(replayPrefixReference)
	if err != nil {
		return fmt.Errorf("creating replay reference iter: %w", err)
	}

	for replayIter.First(); replayIter.Valid(); replayIter.Next() {
		value, err := replayIter.ValueAndErr()
		if err != nil {
			_ = replayIter.Close()

			return fmt.Errorf("reading replay reference: %w", err)
		}

		if len(value) != 8 {
			_ = replayIter.Close()

			return fmt.Errorf("replay reference value has %d bytes, want 8", len(value))
		}

		expected[string(replayIter.Key()[1:])] = binary.BigEndian.Uint64(value)
	}

	if err := replayIter.Close(); err != nil {
		return fmt.Errorf("closing replay reference iter: %w", err)
	}

	stored := make(map[string]uint64)

	liveIter, err := c.attrs.References.NewStreamingIter(reader, nil)
	if err != nil {
		return fmt.Errorf("creating stored reference iter: %w", err)
	}

	for liveIter.Next() {
		entry := liveIter.Entry()
		stored[string(entry.CanonicalKey)] = entry.Value.GetTransactionId()
	}

	if err := liveIter.Close(); err != nil {
		return fmt.Errorf("closing stored reference iter: %w", err)
	}

	if err := liveIter.Err(); err != nil {
		return fmt.Errorf("stored reference iter error: %w", err)
	}

	for key, expTxID := range expected {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		rk, ok := parseKey([]byte(key))
		if !ok {
			continue
		}

		if _, known := knownLedgers[rk.LedgerName]; !known {
			continue
		}

		storedTxID, ok := stored[key]
		if !ok {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
				fmt.Sprintf("reference %q on ledger %q is missing from the store (audit assigned it to transaction %d)",
					rk.Reference, rk.LedgerName, expTxID), 0, rk.LedgerName, "", ""))

			continue
		}

		if storedTxID != expTxID {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
				fmt.Sprintf("reference %q on ledger %q points at transaction %d, audit assigned it to %d",
					rk.Reference, rk.LedgerName, storedTxID, expTxID), 0, rk.LedgerName, "", ""))
		}
	}

	for key, storedTxID := range stored {
		rk, ok := parseKey([]byte(key))
		if !ok {
			continue
		}

		if _, known := knownLedgers[rk.LedgerName]; !known {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
				fmt.Sprintf("stored reference %q for non-live ledger %q (transaction %d): DeleteLedger removes reference rows at apply, so this is an unaudited leftover",
					rk.Reference, rk.LedgerName, storedTxID), 0, rk.LedgerName, "", ""))

			continue
		}

		if _, ok := expected[key]; ok {
			continue
		}

		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
			fmt.Sprintf("stored reference %q on ledger %q (transaction %d) was never assigned by the audit",
				rk.Reference, rk.LedgerName, storedTxID), 0, rk.LedgerName, "", ""))
	}

	return nil
}
