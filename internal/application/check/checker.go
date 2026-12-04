package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strconv"

	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check/auditreplay"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attribution"
	domainreplay "github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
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
	store             *dal.Store
	attrs             *attributes.Attributes
	logger            logging.Logger
	auditReplayConfig auditreplay.Config
}

// NewChecker creates a new Checker. Audit verification reads the committed
// secret from the same pinned store snapshot as the history.
func NewChecker(store *dal.Store, attrs *attributes.Attributes, logger logging.Logger) *Checker {
	return NewCheckerWithAuditReplayConfig(store, attrs, logger, auditreplay.DefaultConfig())
}

// NewCheckerWithAuditReplayConfig selects the resource settings for the
// disposable audit replay store.
func NewCheckerWithAuditReplayConfig(store *dal.Store, attrs *attributes.Attributes, logger logging.Logger, config auditreplay.Config) *Checker {
	return &Checker{
		store:             store,
		attrs:             attrs,
		logger:            logger,
		auditReplayConfig: config,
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
	return dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryLog)
}

// readHighestLogKey returns the greatest Log KEY sequence in the store, or 0
// when it holds no Log row. Read off the key, never off the value's `sequence`
// field — see the head comment in pinCheckSnapshot.
func readHighestLogKey(reader dal.PebbleReader) (uint64, error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: []byte{dal.ZoneHistory, dal.SubHistoryLog},
		UpperBound: logPrefixUpperBound(),
	})
	if err != nil {
		return 0, fmt.Errorf("creating log head iterator: %w", err)
	}

	defer func() { _ = iter.Close() }()

	if !iter.Last() {
		return 0, iter.Error()
	}

	return binary.BigEndian.Uint64(iter.Key()[2:10]), nil
}

// auditComparableLog removes fields that cannot be reproduced from the
// chain-bound business order. Post-processing projections injected by
// WriteSet.Merge are checked independently by the exclusion/usage passes.
// Query-checkpoint applied_index is Raft execution metadata: it is deliberately
// excluded from AuditItem.serialized_order, so audit replay has no trustworthy
// value to compare it with. Its consistency with the checkpoint projection is
// checked separately by compareQueryCheckpoints.
func auditComparableLog(log *commonpb.Log, sequence uint64) *commonpb.Log {
	ret := log.CloneVT()
	ret.Sequence = sequence
	if apply := ret.GetPayload().GetApply(); apply != nil && apply.GetLog() != nil {
		apply.Log.PurgedVolumes = nil
		apply.Log.NewKeptVolumes = nil
		apply.Log.EphemeralVolumes = nil
	}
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
	expectedCP := expected.GetPayload().GetCreatedQueryCheckpoint()
	storedCP := stored.GetPayload().GetCreatedQueryCheckpoint()
	if expectedCP == nil || storedCP == nil || expectedCP.GetAppliedIndex() == storedCP.GetAppliedIndex() {
		// Other replay readers treat the log as immutable.
		return expected
	}
	ret := expected.CloneVT()
	ret.GetPayload().GetCreatedQueryCheckpoint().AppliedIndex = storedCP.GetAppliedIndex()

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
func (c *Checker) Check(ctx context.Context, callback func(*servicepb.CheckStoreEvent)) (retErr error) {
	snap, storedMaxLogSeq, err := c.pinCheckSnapshot()
	if err != nil {
		return err
	}
	defer func() { _ = snap.Close() }()
	// Audit evidence and log-derived projections share a scratch store.
	replay, err := newReplayStore(ctx)
	if err != nil {
		return fmt.Errorf("creating replay store: %w", err)
	}
	defer func() {
		if err := replay.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("closing projection replay store: %w", err))
		}
	}()

	chainBound, folds, auditExpected, err := c.verifyCheckAudit(ctx, snap, replay, callback)
	if err != nil {
		return err
	}
	defer func() {
		if err := auditExpected.result.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("closing audit replay result: %w", err))
		}
	}()

	state, err := c.replayLogs(ctx, snap, replay, storedMaxLogSeq, auditExpected, chainBound, folds.bounds, callback)
	if err != nil {
		return err
	}

	auditExpected.logs = auditExpectedLogs{}
	if err := auditExpected.result.CloseLogs(); err != nil {
		return fmt.Errorf("closing audit-derived log scan: %w", err)
	}

	return c.compareProjections(ctx, snap, folds, state, auditExpected.result.Reader(), callback)
}

// checkReplayState contains the audit-derived projections produced by the single
// forward log scan. Its fields are private to the checker phases.
type checkReplayState struct {
	replay                  *replayStore
	observed                storedLogObservations
	reversions              *reversionProjection
	auditComplete           bool
	numscripts              numscriptProjection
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

	// The store head, read off the Pebble KEY of the last Log row rather than
	// off the value's `sequence` field (query.ReadLastSequence). ONE head, used
	// for progress sizing and the audit-derived bound comparison below.
	//
	// The value's field is not hash-bound, and editing it is itself a reported
	// finding (CHECK_STORE_ERROR_TYPE_LOG_SEQUENCE_MISMATCH), so a head taken
	// from it could be moved by the same edit this run is meant to catch — it
	// would move the progress total. The bound therefore sits on the key.
	//
	// Read here rather than accumulated in the log loop below because progress
	// needs the total before the first row is read. `snap` is a pinned
	// snapshot, so this read and the loop see the same rows and cannot disagree.
	storedMaxLogSeq, err := readHighestLogKey(snap)
	if err != nil {
		_ = snap.Close()

		return nil, 0, fmt.Errorf("getting last sequence: %w", err)
	}

	return snap, storedMaxLogSeq, nil
}

// verifyCheckAudit verifies the complete audit chain, including histories
// containing only rejected proposals and no log rows.
func (c *Checker) verifyCheckAudit(ctx context.Context, snap dal.PebbleReader, replay *replayStore, callback func(*servicepb.CheckStoreEvent)) (_ *chainBoundState, _ chainVerifierFolds, _ *auditVerification, retErr error) {
	// chainBound aggregates the audit-derived state feeding
	// verifySkippedOrder: references, reverted, metadata timeline,
	// account-type timeline, per-ledger nextTxID counter, and the set
	// of ledgers whose CreateLedger was observed.
	chainBound := newChainBoundState()
	chainBound.logEvidence.replay = replay

	// The coverage verifiers the audit walk folds into. Grouped because they
	// share one suppression contract, not merely because they travel together —
	// see chainVerifierFolds.
	folds := newChainVerifierFolds(replay)

	// Verify the audit hash chain before log replay. This iterates every
	// audit entry and recomputes each hash from the stored orders. Populates
	// expectedSkippable + layers the audit-chain mutations onto chainBound
	// and the signing orders onto `signing`.
	auditKey, err := query.ReadAuditKey(snap)
	if err != nil {
		return nil, chainVerifierFolds{}, nil, fmt.Errorf("reading audit key for checker: %w", err)
	}
	auditHead, err := query.ReadLastAuditEntry(snap)
	if err != nil {
		return nil, chainVerifierFolds{}, nil, fmt.Errorf("reading audit head for checker: %w", err)
	}
	if auditHead != nil && auditKey == nil {
		return nil, chainVerifierFolds{}, nil, errors.New("audit key missing while history exists")
	}
	skipFilter, err := c.verifyAuditItemsWithFilter(ctx, snap, callback)
	if err != nil {
		return nil, chainVerifierFolds{}, nil, fmt.Errorf("verifying audit item membership: %w", err)
	}
	chainBound.skipMetadataTimeline = !skipFilter.trackMetadata
	chainBound.skipReferenceTimeline = !skipFilter.trackReferences
	replayer, err := auditreplay.New(ctx, c.logger, string(auditKey), c.auditReplayConfig)
	if err != nil {
		return nil, chainVerifierFolds{}, nil, fmt.Errorf("creating audit-derived replay: %w", err)
	}
	defer func() {
		// Finish transfers ownership of the temporary store on success.
		if err := replayer.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("closing audit-derived replay: %w", err))
		}
	}()
	auditExpected, err := c.verifyAuditHashChain(ctx, snap, string(auditKey), replayer, chainBound, folds, callback)
	if err != nil {
		return nil, chainVerifierFolds{}, nil, fmt.Errorf("verifying audit hash chain: %w", err)
	}
	logs, err := replayer.Finish(ctx)
	if err != nil {
		return nil, chainVerifierFolds{}, nil, fmt.Errorf("opening audit-derived log stream: %w", err)
	}
	auditExpected.logs.source = logs
	auditExpected.result = logs

	return chainBound, folds, auditExpected, nil
}

// replayLogs scans the pinned primary snapshot once and derives the state used
// by the projection checks. The audit-derived logs remain the business oracle.
func (c *Checker) replayLogs(ctx context.Context, snap dal.PebbleReader, replay *replayStore, storedMaxLogSeq uint64, auditExpected *auditVerification, chainBound *chainBoundState, bounds *logBoundsVerifier, callback func(*servicepb.CheckStoreEvent)) (*checkReplayState, error) {
	expectedSkippable := make(map[uint64]*expectedSkippableOrder, 1)

	proposalBoundaries, err := c.newProposalBoundaryReader(snap)
	if err != nil {
		return nil, fmt.Errorf("reading proposal log boundaries: %w", err)
	}
	defer func() { _ = proposalBoundaries.Close() }()

	// State tracked during log replay
	var (
		numscripts = numscriptProjection{replay: replay}

		nextQueryCheckpointID   = uint64(1)
		queryCheckpointSchedule string
	)

	reversions := newReversionProjection(replay)
	exclusions := exclusionProjection{replay: replay}
	exclusionCollector := func(ledger, account, asset, color string) error {
		return exclusions.add(auditedExclusion, ledger, account, asset, color)
	}

	nextProposalEnd, hasProposalEnd, err := proposalBoundaries.Next()
	if err != nil {
		return nil, fmt.Errorf("reading first proposal log boundary: %w", err)
	}

	var ephemeralPurgeBuffer *ephemeralPurgeBuffer
	var bufferPostings domainreplay.BufferPostings
	if hasProposalEnd {
		ephemeralPurgeBuffer = newEphemeralPurgeBuffer(ctx, replay)
		bufferPostings = ephemeralPurgeBuffer.add
	}

	matchAccountType := func(ledger, address string) (commonpb.AccountTypeReader, error) {
		return replay.matchAccountType(ctx, ledger, address)
	}

	var replayWriter domainreplay.Writer = replay
	fragmentsEnabled, err := query.FragmentedStorageEnabled(snap)
	if err != nil {
		return nil, fmt.Errorf("reading log storage schema: %w", err)
	}
	// Pass 1: Single forward iterator over all logs.
	logIter, err := openPrimaryScan(snap, []byte{dal.ZoneHistory, dal.SubHistoryLog}, logPrefixUpperBound())
	if err != nil {
		return nil, fmt.Errorf("creating log iterator: %w", err)
	}

	defer func() { _ = logIter.Close() }()

	expectedSeq := uint64(1)

	// What the loop measures about the stored rows, for logBoundsVerifier.compare
	// below. Every field is read off the Pebble key and recorded BEFORE the
	// row's value is examined, so a row skipped as LOG_SEQUENCE_MISMATCH still
	// counts as a position the store occupies.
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

		// Extract sequence from key: [ZoneHistory(1)][SubHistoryLog(1)][sequence(8)]
		seq := binary.BigEndian.Uint64(logIter.Key()[2:10])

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

		for ephemeralPurgeBuffer != nil && hasProposalEnd && seq > nextProposalEnd {
			if err := ephemeralPurgeBuffer.flush(matchAccountType, exclusionCollector); err != nil {
				return nil, fmt.Errorf("flushing replay ephemeral purge at missing log boundary %d: %w", nextProposalEnd, err)
			}

			nextProposalEnd, hasProposalEnd, err = proposalBoundaries.Next()
			if err != nil {
				return nil, fmt.Errorf("reading next proposal log boundary: %w", err)
			}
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

		value, err := logIter.ValueAndErr()
		if err != nil {
			return nil, fmt.Errorf("reading log %d value: %w", seq, err)
		}

		decoded, err := decodeStoredAuditLogRecord(value, snap, fragmentsEnabled)
		if err != nil {
			return nil, fmt.Errorf("unmarshaling log %d: %w", seq, err)
		}
		if decoded.fragmented != nil {
			// The split shell owns its bytes. Release the outer iterator
			// while the nested scan streams a potentially long cascade.
			if err := logIter.suspend(); err != nil {
				return nil, err
			}
		}
		log := decoded.log
		storedLog := log

		// A Log row states its own sequence twice: in the Pebble key and in the
		// value's `sequence` field. Nothing binds the two — Log rows are not
		// part of the audit hash chain — and query.ReadLastSequence reads the
		// field off the last row, so editing that one field moves the head the
		// whole run is sized against. That is why the divergence is reported,
		// and why logBoundsVerifier derives the stored head from the KEY.
		//
		// The row is still replayed, under its key sequence. The field is not an
		// input to replay: every consumer below takes the key-derived `seq`. And
		// no Log row is hash-bound, so a divergent `sequence` field is evidence
		// that one field was edited, not evidence that the payload is
		// untrustworthy — skipping the row would suppress the elision check and
		// emit a cascade of volume, boundary and transaction findings that
		// misdescribe a store whose log is present and readable.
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
		expectedLog, err := auditExpected.logs.find(ctx, seq)
		if err != nil {
			return nil, fmt.Errorf("reading audit-derived log at sequence %d: %w", seq, err)
		}
		if expectedLog != nil {
			equal, err := auditExpected.equalLog(ctx, seq, decoded, expectedLog)
			if err != nil {
				return nil, fmt.Errorf("comparing audit-derived log at sequence %d: %w", seq, err)
			}
			if !equal {
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_PAYLOAD_MISMATCH,
					fmt.Sprintf("stored log %d payload differs from the log derived from its chain-verified audit order", seq),
					seq, "", "", ""))
			}
			log = auditReplayLogWithExecutionMetadata(expectedLog, storedLog)
		} else if err := decoded.verifyFragmentStructure(ctx, seq); err != nil {
			return nil, fmt.Errorf("checking fragments of unaudited log %d: %w", seq, err)
		}

		// Exclusion annotations are themselves stored projections. Collect them
		// from the actual row before the audit-derived replacement above is replayed.
		if apply := storedLog.GetPayload().GetApply(); apply != nil && apply.GetLog() != nil {
			ledgerName := apply.GetLedgerName()
			for _, v := range apply.GetLog().GetPurgedVolumes() {
				if err := exclusions.add(storedExclusion, ledgerName, v.GetAccount(), v.GetAsset(), v.GetColor()); err != nil {
					return nil, err
				}
			}
			for _, v := range apply.GetLog().GetEphemeralVolumes() {
				if err := exclusions.add(storedExclusion, ledgerName, v.GetAccount(), v.GetAsset(), v.GetColor()); err != nil {
					return nil, err
				}
			}
		}

		// Hash chain verification is now done via audit entries (see audit hash pass below).

		// The verifier only queries evidence for the current physical log key.
		clear(expectedSkippable)
		skipOrder, err := chainBound.logEvidence.read(replayPrefixSkipEvidence, seq)
		if err != nil {
			return nil, err
		}
		if skipOrder != nil {
			expectedSkippable[seq] = skippableEvidence(skipOrder)
		}

		// 2. Replay log to update expected state
		if err := numscripts.observe(log); err != nil {
			return nil, err
		}
		if log.GetPayload() != nil {
			switch payload := log.GetPayload().GetType().(type) {
			case *commonpb.LogPayload_CreateLedger:
				if payload.CreateLedger != nil {
					name := payload.CreateLedger.GetName()
					if err := replay.observeLedgerLife(name, true); err != nil {
						return nil, err
					}
					if err := replay.seedAccountTypes(name, payload.CreateLedger.GetAccountTypes()); err != nil {
						return nil, err
					}
				}
			case *commonpb.LogPayload_DeleteLedger:
				if payload.DeleteLedger != nil {
					name := payload.DeleteLedger.GetName()
					if err := replay.observeLedgerLife(name, false); err != nil {
						return nil, err
					}

					// DeleteLedger physically purges the ledger's rows in the
					// same apply (WriteSet.Merge phase 4) — mirror it on the
					// replayed expectations, or the volume/metadata/tx/reference
					// comparisons would expect data the store correctly lacks.
					if err := replay.deleteLedgerData(name); err != nil {
						return nil, fmt.Errorf("purging replay rows for deleted ledger %q: %w", name, err)
					}
				}
			case *commonpb.LogPayload_CreatedQueryCheckpoint:
				if cp := payload.CreatedQueryCheckpoint; cp != nil {
					if err := replay.saveCheckpoint(cp.GetCheckpointId(), cp); err != nil {
						return nil, err
					}
					if cp.GetCheckpointId() >= nextQueryCheckpointID {
						nextQueryCheckpointID = cp.GetCheckpointId() + 1
					}
				}
			case *commonpb.LogPayload_DeletedQueryCheckpoint:
				if cp := payload.DeletedQueryCheckpoint; cp != nil {
					if err := replay.deleteCheckpoint(cp.GetCheckpointId()); err != nil {
						return nil, err
					}
				}
			case *commonpb.LogPayload_SetQueryCheckpointSchedule:
				queryCheckpointSchedule = payload.SetQueryCheckpointSchedule.GetCron()
			case *commonpb.LogPayload_DeleteQueryCheckpointSchedule:
				queryCheckpointSchedule = ""
			case *commonpb.LogPayload_Apply:
				if payload.Apply != nil {
					ledgerName := payload.Apply.GetLedgerName()

					life, err := replay.ledgerLife(ledgerName)
					if err != nil {
						return nil, err
					}
					if life&ledgerLive == 0 {
						callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_UNKNOWN_LEDGER,
							fmt.Sprintf("log %d references unknown ledger %q", seq, ledgerName),
							seq, ledgerName, "", ""))

						continue
					}

					if payload.Apply.GetLog() != nil && payload.Apply.GetLog().GetData() != nil {
						metadataOrder, err := chainBound.logEvidence.read(replayPrefixSavedMetadataEvidence, seq)
						if err != nil {
							return nil, err
						}
						if metadataOrder != nil {
							verifySavedMetadataAgainstAuditedOrder(ledgerName, seq, payload.Apply.GetLog().GetData(), metadataOrder, callback)
						}

						if err := domainreplay.ReplayLedgerLog(ledgerName, seq, payload.Apply.GetLog().GetData(), payload.Apply.GetLog().GetDate(), replayWriter, matchAccountType, bufferPostings); err != nil {
							return nil, fmt.Errorf("replaying log %d: %w", seq, err)
						}

						// Verify the transaction's post-commit volume snapshot
						// against the replay state NOW: ReplayLedgerLog has applied
						// this entry's postings but the buffered ephemeral purge only
						// flushes at the proposal boundary below, so the replay holds
						// the exact pre-purge state the FSM captured. The buffered
						// path is active whenever any transaction exists (every apply
						// has a successful audit entry → a proposal boundary → a
						// non-nil buffer); the guard keeps the single-log inline-purge
						// fallback (post-purge state) from producing false mismatches.
						if ephemeralPurgeBuffer != nil {
							if err := compareTransactionPostCommitVolumes(ctx, ledgerName, seq, payload.Apply.GetLog().GetData(), replay, callback); err != nil {
								return nil, fmt.Errorf("verifying post-commit volumes for log %d: %w", seq, err)
							}
						}

						if err := replay.observeIndex(ledgerName, payload.Apply.GetLog().GetData()); err != nil {
							return nil, err
						}

						if err := reversions.observe(ledgerName, seq, payload.Apply.GetLog().GetData(), callback); err != nil {
							return nil, err
						}

						if err := verifySkippedOrder(ledgerName, seq, payload.Apply.GetLog().GetData(), expectedSkippable, chainBound, callback); err != nil {
							return nil, err
						}

						// Accumulate the LedgerLog eviction lists (draining
						// = PurgedVolumes, pure ephemeral = EphemeralVolumes)
						// into the stored projection while we have the log
						// in hand; AppliedProposal.TransientVolumes is added
						// in a single pass below. Both eviction lists share
						// the same "excluded from normal state" semantics
						// — the split exists to compact log payloads on
						// ephemeral-heavy workloads (EN-1422).
					}
				}
			}
		}

		// Elision guard: run at every seq (outside the payload switch) so
		// it also fires for tampered projections that never reach the
		// well-formed Apply branch above — non-Apply payloads, nil
		// Apply.Log, or nil Data — where verifySkippedOrder is unreachable.
		if err := dispatchElisionCheck(seq, log, expectedSkippable, chainBound, callback); err != nil {
			return nil, err
		}

		if ephemeralPurgeBuffer != nil && hasProposalEnd && seq == nextProposalEnd {
			if err := ephemeralPurgeBuffer.flush(matchAccountType, exclusionCollector); err != nil {
				return nil, fmt.Errorf("flushing replay ephemeral purge at log %d: %w", seq, err)
			}

			nextProposalEnd, hasProposalEnd, err = proposalBoundaries.Next()
			if err != nil {
				return nil, fmt.Errorf("reading next proposal log boundary: %w", err)
			}
		}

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

	// No later pass uses this cursor. Release its read state before the
	// independent fragment ownership scan and the final replay flush.
	if err := logIter.Close(); err != nil {
		return nil, fmt.Errorf("closing log iterator: %w", err)
	}
	if err := verifySigningFragmentOwners(ctx, snap, fragmentsEnabled); err != nil {
		return nil, fmt.Errorf("checking signing fragment ownership: %w", err)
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

	if ephemeralPurgeBuffer != nil {
		if err := ephemeralPurgeBuffer.flush(matchAccountType, exclusionCollector); err != nil {
			return nil, fmt.Errorf("flushing final replay ephemeral purge: %w", err)
		}
	}

	// Pull the AppliedProposal.TransientVolumes side of the stored
	// projection. Combined with the LedgerLog.PurgedVolumes already
	// accumulated above, `stored` now represents the full per-ledger
	// exclusion set the index builder will consume.
	if err := c.collectStoredTransientVolumes(ctx, snap, exclusions); err != nil {
		return nil, fmt.Errorf("reading applied proposals for exclusion check: %w", err)
	}

	// Compare the stored projection against the replay-derived ground
	// truth. Mismatches indicate either:
	//   - a corrupted AppliedProposal / LedgerLog record (tampering or
	//     hardware fault on the projection caches), or
	//   - an FSM bug emitting projections that disagree with what
	//     SimulateEphemeralPurge / partitionVolumes would produce for
	//     the same orders.
	// Both turn into spurious index entries downstream, so we surface
	// them via EXCLUSION_RECORD_MISMATCH for human review.
	if err := exclusions.compare(ctx, callback); err != nil {
		return nil, err
	}

	return &checkReplayState{
		replay: replay, observed: observed,
		reversions:              reversions,
		auditComplete:           auditExpected.complete,
		numscripts:              numscripts,
		nextQueryCheckpointID:   nextQueryCheckpointID,
		queryCheckpointSchedule: queryCheckpointSchedule,
	}, nil
}

// compareProjections checks stored rows against the completed replay and audit
// folds, in the same order in which Check historically emitted findings.
func (c *Checker) compareProjections(ctx context.Context, snap dal.PebbleReader, folds chainVerifierFolds, state *checkReplayState, audited dal.OrderedReader, callback func(*servicepb.CheckStoreEvent)) error {
	replay := state.replay
	observed := state.observed
	signing, bounds := folds.signing, folds.bounds

	// Comparison passes: expected = replayed state. A cell SimulateEphemeralPurge
	// deleted from the replay store must be absent from the live store too.
	c.compareVolumes(ctx, snap, replay, callback)
	c.compareMetadata(ctx, snap, replay, callback)
	c.compareTransactions(ctx, snap, replay, callback)
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := c.compareIndexes(ctx, snap, replay, callback); err != nil {
		return err
	}

	if err := c.compareMirrorV2LogID(ctx, snap, replay, callback); err != nil {
		return err
	}

	// Compare the highest stored log key against the range the audit chain
	// accounts for. This is the only pass that can see a deleted log TAIL: the
	// interior gap scan above needs a surviving row above the hole, and every
	// projection rebuilt from the surviving prefix is self-consistent.
	bounds.compare(observed, callback)

	if err := folds.ledgerPolicy.compare(ctx, snap, audited, c.attrs, callback); err != nil {
		return err
	}

	// A verified prefix cannot justify final allocation state. The canonical
	// audit replay exports its boundaries only when the whole replay completed.
	if state.auditComplete {
		if err := c.compareBoundaries(ctx, snap, audited, callback); err != nil {
			return err
		}
	}

	if err := c.compareReferences(ctx, snap, replay, callback); err != nil {
		return err
	}

	// The signing projections are cluster-global, not per-ledger, so they can
	// hold rows over a store with no logs at all — and every successful signing
	// order writes a log (processOrder gives each returned payload a global
	// sequence), so a log-less store proves the audit registered no key. The
	// expectation is then legitimately empty and every stored row is unaudited:
	// skipping the comparison would hide exactly the injected-key class this
	// pass exists to report.
	if err := signing.compare(ctx, snap, callback); err != nil {
		return fmt.Errorf("comparing signing projections: %w", err)
	}

	if err := folds.ledgerMetadata.compare(ctx, snap, c.attrs, callback); err != nil {
		return fmt.Errorf("comparing ledger metadata: %w", err)
	}

	if err := state.reversions.compare(ctx, snap, func(name string) (bool, error) {
		life, err := replay.ledgerLife(name)

		return life&ledgerLive != 0, err
	}, callback); err != nil {
		return err
	}

	if err := state.numscripts.compare(ctx, snap, c.attrs, callback); err != nil {
		return err
	}

	// An empty audit-derived set still detects injected checkpoint rows.
	if err := compareQueryCheckpoints(ctx, snap, replay, callback); err != nil {
		return err
	}
	if state.auditComplete {
		if err := c.compareQueryCheckpointControls(snap, state.nextQueryCheckpointID, state.queryCheckpointSchedule, callback); err != nil {
			return err
		}
	}

	return ctx.Err()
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

// collectStoredTransientVolumes walks the AppliedProposal stream and feeds
// every (ledger, account, asset, color) declared in TransientVolumes into
// the addStored callback. Paired with the LedgerLog.PurgedVolumes captured
// during the replay loop, this builds the "stored" projection the checker
// compares against the audit-derived ground truth.
func (c *Checker) collectStoredTransientVolumes(
	ctx context.Context,
	reader dal.PebbleReader,
	exclusions exclusionProjection,
) error {
	proposals, err := query.ReadAppliedProposals(ctx, reader, nil)
	if err != nil {
		return fmt.Errorf("reading applied proposals: %w", err)
	}

	defer func() { _ = proposals.Close() }()

	for {
		entry, err := proposals.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}

			return fmt.Errorf("reading applied proposal: %w", err)
		}

		for ledgerName, volumeList := range entry.GetTransientVolumes() {
			for _, v := range volumeList.GetVolumes() {
				if err := exclusions.add(storedExclusion, ledgerName, v.GetAccount(), v.GetAsset(), v.GetColor()); err != nil {
					return err
				}
			}
		}
	}
}

// compareVolumes compares the replayed volumes with the live rows. A key absent
// on either side counts as zero, so values alone cannot tell an absent cell
// from a persisted zero row; a cell in `excluded` with no replay delta was
// purged and never re-funded, and any live row for it is reported.
func (c *Checker) compareVolumes(ctx context.Context, reader dal.PebbleReader, replay *replayStore, callback func(*servicepb.CheckStoreEvent)) int {
	errorCount := 0
	emit := func(message string, key domain.VolumeKey) {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
			message, 0, key.LedgerName, key.Account, key.Asset))
		errorCount++
	}

	err := mergeProjection(ctx, reader, c.attrs.Volume, replay, replayPrefixVolume, "volume", decodeReplayVolume,
		func(rawKey []byte, actual, expected *raftcmdpb.VolumePair) error {
			var key domain.VolumeKey
			if err := key.Unmarshal(rawKey); err != nil {
				emit(fmt.Sprintf("unparseable volume projection key %x: %v", rawKey, err), domain.VolumeKey{})

				return nil
			}

			if expected == nil && actual != nil {
				excluded, err := (exclusionProjection{replay: replay}).contains(key)
				if err != nil {
					return err
				}
				if excluded {
					emit(fmt.Sprintf("volume row survives replay purge for %s/%s: got %s/%s",
						key.Account, key.Asset, actual.GetInput().ToBigInt().String(), actual.GetOutput().ToBigInt().String()), key)

					return nil
				}
			}

			expectedInput, expectedOutput := expected.GetInput().ToBigInt(), expected.GetOutput().ToBigInt()
			actualInput, actualOutput := actual.GetInput().ToBigInt(), actual.GetOutput().ToBigInt()
			if expectedInput.Cmp(actualInput) != 0 {
				emit(fmt.Sprintf("input mismatch for %s/%s: expected %s, got %s",
					key.Account, key.Asset, expectedInput.String(), actualInput.String()), key)
			}
			if expectedOutput.Cmp(actualOutput) != 0 {
				emit(fmt.Sprintf("output mismatch for %s/%s: expected %s, got %s",
					key.Account, key.Asset, expectedOutput.String(), actualOutput.String()), key)
			}

			return nil
		})
	if err != nil {
		emit(err.Error(), domain.VolumeKey{})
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
	emit := func(message string, key domain.MetadataKey) {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
			message, 0, key.LedgerName, key.Account, ""))
		errorCount++
	}

	err := mergeProjection(ctx, reader, c.attrs.Metadata, replay, replayPrefixMetadata, "metadata", decodeReplayMetadata,
		func(rawKey []byte, actual, expected *commonpb.MetadataValue) error {
			var key domain.MetadataKey
			if err := key.Unmarshal(rawKey); err != nil {
				emit(fmt.Sprintf("unparseable metadata projection key %x: %v", rawKey, err), domain.MetadataKey{})

				return nil
			}

			switch {
			case expected != nil && actual == nil:
				emit(fmt.Sprintf("metadata missing for %s/%s: expected %s", key.Account, key.Key, metaValueDisplay(expected)), key)
			case expected == nil && actual != nil:
				emit(fmt.Sprintf("unexpected metadata for %s/%s: got %s", key.Account, key.Key, metaValueDisplay(actual)), key)
			case expected != nil && !expected.EqualVT(actual):
				emit(fmt.Sprintf("metadata mismatch for %s/%s: expected %s, got %s",
					key.Account, key.Key, metaValueDisplay(expected), metaValueDisplay(actual)), key)
			}

			return nil
		})
	if err != nil {
		emit(err.Error(), domain.MetadataKey{})
	}

	return errorCount
}

// compareTransactions compares the union of replayed and live transaction
// states. A live-only row has no matching audited transaction; a replay-only
// row is missing from the primary store. Read failures emit a finding too.
func (c *Checker) compareTransactions(ctx context.Context, reader dal.PebbleReader, replay *replayStore, callback func(*servicepb.CheckStoreEvent)) int {
	errorCount := 0
	emit := func(message string, key domain.TransactionKey) {
		callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH,
			message, key.LedgerName, key.ID))
		errorCount++
	}

	split, err := query.FragmentedStorageEnabled(reader)
	if err != nil {
		emit(fmt.Sprintf("reading transaction storage layout: %v", err), domain.TransactionKey{})

		return errorCount
	}
	if split {
		c.compareSplitTransactions(ctx, reader, replay, emit)

		return errorCount
	}

	if err := verifyTransactionFieldOwners(ctx, reader, false, emit); err != nil {
		emit(err.Error(), domain.TransactionKey{})

		return errorCount
	}

	metadataRows := replay.newPrefixIter(replayPrefixTransactionMetadata)
	metadata := transactionFieldScan{rows: metadataRows, valid: metadataRows.First()}
	if err := metadataRows.Error(); err != nil {
		emit(fmt.Sprintf("starting replay transaction metadata scan: %v", err), domain.TransactionKey{})
		_ = metadataRows.Close()

		return errorCount
	}

	postingRows := replay.newPrefixIter(replayPrefixTransactionPosting)
	postings := transactionFieldScan{rows: postingRows, valid: postingRows.First()}
	if err := postingRows.Error(); err != nil {
		emit(fmt.Sprintf("starting replay posting scan: %v", err), domain.TransactionKey{})
		_ = postingRows.Close()
		_ = metadataRows.Close()

		return errorCount
	}

	err = mergeProjection(ctx, reader, c.attrs.Transaction, replay, replayPrefixTransaction, "transaction", decodeReplayTransaction,
		func(rawKey []byte, actual, expected *commonpb.TransactionState) error {
			var key domain.TransactionKey
			if err := key.Unmarshal(rawKey); err != nil {
				emit(fmt.Sprintf("unparseable transaction projection key %x: %v", rawKey, err), domain.TransactionKey{})

				return nil
			}

			if expected == nil {
				emit(fmt.Sprintf("unexpected transaction in live store for tx %d (no matching log)", key.ID), key)

				return nil
			}
			if actual == nil {
				emit(fmt.Sprintf("transaction state missing for tx %d", key.ID), key)

				return nil
			}

			actualMetadata := actual.GetMetadata()
			actualPostings, inlinePostings := actual.GetPostings(), expected.GetPostings()
			actual.Metadata, actual.Postings, expected.Postings = nil, nil, nil
			sameBase := proto.Equal(expected, actual)
			actual.Metadata, actual.Postings, expected.Postings = actualMetadata, actualPostings, inlinePostings

			sameMetadata, err := metadata.equalMetadata(ctx, rawKey, actualMetadata)
			if err != nil {
				return err
			}
			samePostings, err := postings.equalPostings(ctx, rawKey, actualPostings, inlinePostings)
			if err != nil {
				return err
			}
			if !sameBase || !sameMetadata || !samePostings {
				emit(fmt.Sprintf("transaction state mismatch for tx %d: stored fields differ from replay", key.ID), key)
			}

			return nil
		})
	if err != nil {
		emit(err.Error(), domain.TransactionKey{})
	}

	if err := metadataRows.Close(); err != nil {
		emit(fmt.Sprintf("closing replay transaction metadata scan: %v", err), domain.TransactionKey{})
	}

	if err := postingRows.Close(); err != nil {
		emit(fmt.Sprintf("closing replay posting scan: %v", err), domain.TransactionKey{})
	}

	return errorCount
}

// compareTransactionPostCommitVolumes verifies the immutable post-commit
// volume snapshot stored on a created or reverted Transaction (invariant #8:
// the Transaction is a projection of the audited order, so the checker must
// re-derive it). The FSM captures the snapshot right after the transaction's
// postings apply and BEFORE the proposal's ephemeral purge, which is exactly
// the replay state at this call site (the buffered purge has not yet flushed).
//
// The snapshot must hold exactly one row per unique (account, asset, color)
// tuple the postings touch, each equal to the replayed cumulative volume at
// this sequence, mirroring compareVolumes.
//
// A missing, extra, duplicated, unparsable, or divergent row is tampering (or
// an FSM projection bug) and emits CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH.
// Returns a non-nil error on replay-store read or write failure, which the
// caller surfaces as a fatal checker error.
func compareTransactionPostCommitVolumes(
	ctx context.Context,
	ledgerName string,
	seq uint64,
	data *commonpb.LedgerLogPayload,
	replay *replayStore,
	callback func(*servicepb.CheckStoreEvent),
) (retErr error) {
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

	emit := func(account, asset, color, msg string) {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH,
			fmt.Sprintf("tx %d: post-commit volume %s for %s/%s/color=%q", tx.GetId(), msg, account, asset, color),
			seq, ledgerName, account, asset))
	}

	// Index the stored snapshot, flagging duplicate rows for the same tuple.
	index := newPostCommitVolumeIndex(replay, tx)
	defer func() { retErr = errors.Join(retErr, index.close()) }()

	for account, byAssets := range tx.GetPostCommitVolumes().GetVolumesByAccount() {
		for _, entry := range byAssets.GetVolumes() {
			if err := ctx.Err(); err != nil {
				return err
			}
			k := postCommitTuple{account: account, asset: entry.GetAsset(), color: entry.GetColor()}
			dup, err := index.putStored(k, entry.GetVolumes())
			if err != nil {
				return fmt.Errorf("indexing post-commit volume for tx %d: %w", tx.GetId(), err)
			}
			if dup {
				emit(k.account, k.asset, k.color, "has a duplicate row")
			}
		}
	}

	// Every touched tuple must be present and equal to the replayed volume.
	var keyBuf []byte
	for _, posting := range tx.GetPostings() {
		if err := ctx.Err(); err != nil {
			return err
		}
		for _, account := range [2]string{posting.GetSource(), posting.GetDestination()} {
			k := postCommitTuple{account: account, asset: posting.GetAsset(), color: posting.GetColor()}
			seen, err := index.markSeen(k)
			if err != nil {
				return fmt.Errorf("tracking post-commit volume for tx %d: %w", tx.GetId(), err)
			}
			if seen {
				continue
			}

			keyBuf = domain.NewVolumeKey(ledgerName, account, posting.GetAsset(), posting.GetColor()).AppendBytes(keyBuf[:0])

			wantInput, wantOutput, _, err := replay.getPostCommitVolumeU256(keyBuf)
			if err != nil {
				return fmt.Errorf("reading replay volume for post-commit check tx %d: %w", tx.GetId(), err)
			}

			stored, ok, err := index.consume(k)
			if err != nil {
				return fmt.Errorf("reading indexed post-commit volume for tx %d: %w", tx.GetId(), err)
			}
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

			var wantInBuf, wantOutBuf [32]byte
			wantInput.PutUint256(wantInBuf[:])
			wantOutput.PutUint256(wantOutBuf[:])
			wantInMag := bytes.TrimLeft(wantInBuf[:], "\x00")
			wantOutMag := bytes.TrimLeft(wantOutBuf[:], "\x00")

			if !bytes.Equal(stored.GetInput().GetMagnitude(), wantInMag) || !bytes.Equal(stored.GetOutput().GetMagnitude(), wantOutMag) {
				gotInput, _ := stored.GetInput().ToBigInt()
				gotOutput, _ := stored.GetOutput().ToBigInt()
				emit(k.account, k.asset, k.color,
					fmt.Sprintf("mismatch: stored(input=%s output=%s) != expected(input=%s output=%s)",
						gotInput, gotOutput, wantInput.ToBig(), wantOutput.ToBig()))
			}
		}
	}

	// Only rows untouched by the postings remain.
	return index.visitUnexpected(ctx, func(k postCommitTuple) {
		emit(k.account, k.asset, k.color, "is unexpected (not touched by the transaction)")
	})
}

// verifyAuditHashChain iterates all audit entries, recomputes each hash
// from the stored orders, and verifies the chain from genesis. Reports
// CHECK_STORE_ERROR_TYPE_HASH_MISMATCH on the first mismatch.
//
// chainBound is populated with the audit-chain mutations: per-ledger
// references, reverted tx-ids, metadata / account-type timelines, nextTxID
// counters, and ledgerCreationSeen. It is built from chain-bound
// `serialized_order` so a tampered LedgerLog projection cannot forge a
// "prior claim" for a fake skip.
//
// signing collects the signing orders of every chain-verified entry the same
// way. The comparison against the stored keys / config runs at the Check()
// call site.
//
// Returns expectedSkippable: the per-log-seq skippable_reasons whitelist +
// reason correlator re-derived from the chain-bound Orders, consumed by
// verifySkippedOrder.
//
// The LedgerLog projection is not hash-chain bound, so without these
// checks a tampered skip log could let a fabricated outcome slip past
// Check().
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

func newChainVerifierFolds(replay *replayStore) chainVerifierFolds {
	return chainVerifierFolds{
		signing:        newSigningVerifier(replay),
		ledgerMetadata: &ledgerMetadataVerifier{replay: replay},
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

type auditVerification struct {
	complete bool
	logs     auditExpectedLogs
	result   *state.AuditReplayResult
}

func (c *Checker) verifyAuditHashChain(
	ctx context.Context,
	reader dal.PebbleReader,
	auditKey string,
	replayer *state.AuditReplayer,
	chainBound *chainBoundState,
	folds chainVerifierFolds,
	callback func(*servicepb.CheckStoreEvent),
) (_ *auditVerification, retErr error) {
	auditCursor, err := openPrimaryAuditEntries(reader)
	if err != nil {
		return nil, fmt.Errorf("reading audit entries: %w", err)
	}

	defer func() { _ = auditCursor.Close() }()

	itemStream, err := newAuditItemStream(reader)
	if err != nil {
		return nil, err
	}
	defer func() { _ = itemStream.Close() }()

	// Only retain expectations for frozen rows in the pinned snapshot.
	idempotency := &idempotencyExpectations{}
	defer func() {
		if err := idempotency.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("closing idempotency scratch index: %w", err))
		}
	}()
	if err := idempotency.collectLive(ctx, reader); err != nil {
		return nil, err
	}

	var (
		lastHash                []byte
		checked                 uint64
		lastExpectedLogSequence uint64
		// hasVerifiedRange records whether the audit range is usable for the
		// idempotency comparison. An empty audit history is a complete,
		// verified range too: it legitimately has no expected outcomes, so
		// every stored outcome is fabricated and must be reported.
		hasVerifiedRange = true
	)
	hashes := auditHashStream{key: auditKey}
	result := &auditVerification{}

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
		headerPayload, headerErr := state.BuildHashedHeaderPayload(entry)
		if headerErr == nil && entry.GetFailure() != nil {
			failure := entry.GetFailure()
			_, headerErr = domain.FailureFactsFromDetails(failure.GetDetails())
		}
		items, computed, buffered, itemsErr := hashes.read(ctx, itemStream, entry, headerPayload, lastHash)
		if itemsErr != nil {
			return nil, fmt.Errorf("reading audit items for sequence %d: %w", entry.GetSequence(), itemsErr)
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

		if !buffered {
			items, err = itemStream.Read(entry.GetSequence())
			if err != nil {
				return nil, fmt.Errorf("reading authenticated audit items for sequence %d: %w", entry.GetSequence(), err)
			}
		}
		if err := idempotency.observe(entry, items); err != nil {
			return nil, err
		}

		// Per-order skippable_reasons whitelist + chain-bound references
		// re-derived from each chain-verified order. Each fresh item carries
		// its own LogSequence, set by buildAuditItems from the order's fresh
		// CreatedLog. On CURRENT stores a replay writes NO audit entry (see
		// state.machine's `if replayed { return }`), so every item is a fresh
		// apply. On UPGRADED stores, legacy pre-f9ee1e829 entries can carry
		// per-order replay REFERENCE items whose LogSequence points at an
		// earlier entry's log; collectExpectedSkippable filters those out via
		// the success [Min,Max] range so each referenced log is folded once.
		// Failure-side entries get LogSequence=0 and contribute nothing.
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
			decoded, err := collectExpectedSkippable(items, success.GetMinLogSequence(), success.GetMaxLogSequence(), nil, chainBound)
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
				logs, replayErr := replayer.Replay(entry.GetTimestamp(), orders, entry.GetRequiredCapabilities()...)
				if replayErr != nil {
					return nil, fmt.Errorf("replaying chain-verified audit entry %d: %w", entry.GetSequence(), replayErr)
				}
				if err := reconcileReplayedChainBound(items, orders, logs, chainBound); err != nil {
					return nil, err
				}
				for _, log := range logs {
					if log.GetSequence() <= lastExpectedLogSequence {
						return nil, fmt.Errorf("invariant: audit replay produced log sequence %d after %d", log.GetSequence(), lastExpectedLogSequence)
					}
					lastExpectedLogSequence = log.GetSequence()
				}
			} else {
				// An incomplete replay cannot substantiate final ledger policy.
				folds.ledgerPolicy.liveTruncated = true
				if err := markUnreplayedExecutionMetadata(items, decoded, chainBound); err != nil {
					return nil, err
				}
			}

			// Fold signing orders from this successful entry, over the SAME fresh-log
			// window collectExpectedSkippable uses. AuditSuccess.{Min,Max}LogSequence
			// are computed only over freshly-created logs, never over reference
			// sequences, so `min <= logSeq <= max` admits exactly this entry's own
			// logs and excludes a legacy pre-f9ee1e829 per-order REFERENCE item
			// pointing back at a log an earlier entry already folded. (A pure-replay
			// entry has min==max==0, so every nonzero logSeq falls outside and is
			// skipped.)
			//
			// The window is load-bearing, not defensive tidiness: register(K) at log
			// 5, revoke(K) at log 10, then a legacy reference item pointing back at
			// log 5 would re-apply the register AFTER the revoke, put K back in the
			// expected set and report a false SIGNING_KEY_MISMATCH against a healthy
			// store. Idempotence does not save it — the orders are individually
			// idempotent, but replaying one out of order is not.
			//
			// Duplicate-sequence items need no dedup here, unlike the nextTxID fold:
			// two items sharing a LogSequence inside [Min,Max] carry the same order,
			// and register (upsert), revoke (delete) and setConfig (assign) all reach
			// the same state applied twice.
			// One entry is one proposal, which is the boundary the FSM's notion of
			// "committed" is defined against (WriteSet.Reset runs once per proposal).
			// The signing cascade needs it to reproduce GetSigningKeyChildren.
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

				if err := folds.signing.applyOrder(ctx, order); err != nil {
					return nil, err
				}
				if err := folds.ledgerMetadata.applyOrder(order); err != nil {
					return nil, err
				}
			}
		}
	}

	if checked > 0 {
		c.logger.Infof("Audit hash chain verified: %d entries checked", checked)
	}

	result.complete = !folds.ledgerPolicy.liveTruncated

	if err := c.compareIdempotencyOutcomes(reader, idempotency, hasVerifiedRange, callback); err != nil {
		return nil, err
	}

	return result, nil
}

// reconcileReplayedChainBound corrects order-derived checker projections using
// the replayed log for each order. Skipped creates, skipped executions, and
// metadata-only scripts consume no transaction ID; skipped orders also write
// no account metadata.
// Created and reverted transactions provide their actual IDs and metadata,
// while a created transaction confirms an ExecuteNumscript reference claim.
// Metadata-only scripts contribute their emitted account metadata instead of
// a speculative transaction slot.
func reconcileReplayedChainBound(items []*auditpb.AuditItem, orders []*raftcmdpb.Order, logs []*commonpb.Log, chainBound *chainBoundState) error {
	bySequence := make(map[uint64]*commonpb.Log, len(logs))
	for _, log := range logs {
		if log != nil {
			bySequence[log.GetSequence()] = log
		}
	}
	for i, order := range orders {
		if i >= len(items) || order == nil {
			continue
		}
		seq := items[i].GetLogSequence()
		log := bySequence[seq]
		if log == nil {
			continue
		}

		ledger := order.GetLedgerScoped().GetLedger()
		if create := order.GetLedgerScoped().GetApply().GetCreateTransaction(); create != nil &&
			log.GetPayload().GetApply().GetLog().GetData().GetOrderSkipped() != nil {
			if _, speculative := chainBound.speculativeCreateTxIDs[seq]; speculative {
				if err := chainBound.rollbackTransactionSlot(ledger); err != nil {
					return err
				}
				if !chainBound.skipMetadataTimeline {
					for account, metadata := range create.GetAccountMetadata() {
						for key := range metadata.GetValues() {
							target := metadataTimelineTarget(false, account)
							if err := chainBound.removeMetadata(ledger, target, key, seq); err != nil {
								return err
							}
						}
					}
				}
			}

			continue
		}
		if execution := order.GetLedgerScoped().GetApply().GetExecuteNumscript(); execution != nil &&
			log.GetPayload().GetApply().GetLog().GetData().GetOrderSkipped() != nil {
			// The order scan could not know the script's outcome. A skipped
			// execution neither consumes a transaction ID nor writes metadata.
			if err := chainBound.rollbackTransactionSlot(ledger); err != nil {
				return err
			}
			if !chainBound.skipMetadataTimeline {
				for account, metadata := range execution.GetAccountMetadata() {
					for key := range metadata.GetValues() {
						target := metadataTimelineTarget(false, account)
						if err := chainBound.removeMetadata(ledger, target, key, seq); err != nil {
							return err
						}
					}
				}
			}

			continue
		}

		// Seed transaction-scoped predicates from the replayed transaction, not
		// from the order-derived counter: a metadata-only order earlier in the
		// same entry consumes no FSM transaction id, so the speculative
		// allocation is one too high for every later create.
		if tx := log.GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction(); tx != nil {
			if !chainBound.skipReferenceTimeline {
				if execution := order.GetLedgerScoped().GetApply().GetExecuteNumscript(); execution != nil && execution.GetReference() != "" {
					if err := chainBound.observeClaim(ledger, execution.GetReference(), seq); err != nil {
						return err
					}
				}
			}
			anchored, err := chainBound.ledgerCreationWitnessed(ledger)
			if err != nil {
				return err
			}
			if anchored {
				if !chainBound.skipReferenceTimeline {
					if err := chainBound.observeOwner(ledger, tx.GetReference(), tx.GetId()); err != nil {
						return err
					}
				}

				if !chainBound.skipMetadataTimeline && len(tx.GetMetadata()) > 0 {
					target := metadataTimelineTarget(true, strconv.FormatUint(tx.GetId(), 10))
					for key := range tx.GetMetadata() {
						if err := chainBound.appendMetadata(ledger, target, key, seq, true); err != nil {
							return err
						}
					}
				}
			}

			continue
		}

		if tx := log.GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction().GetRevertTransaction(); tx != nil {
			if !chainBound.skipMetadataTimeline && len(tx.GetMetadata()) > 0 {
				anchored, err := chainBound.ledgerCreationWitnessed(ledger)
				if err != nil {
					return err
				}
				if anchored {
					target := metadataTimelineTarget(true, strconv.FormatUint(tx.GetId(), 10))
					for key := range tx.GetMetadata() {
						if err := chainBound.appendMetadata(ledger, target, key, seq, true); err != nil {
							return err
						}
					}
				}
			}

			continue
		}

		payload := log.GetPayload().GetApply().GetLog().GetData().GetAccountMetadataUpdated()
		if payload == nil {
			continue
		}
		if next, ok := chainBound.nextTxID[ledger]; ok && next > 1 {
			chainBound.nextTxID[ledger] = next - 1
		}
		if !chainBound.skipMetadataTimeline {
			for account, metadata := range payload.GetAccountMetadata() {
				for key := range metadata.GetValues() {
					if err := chainBound.appendMetadata(ledger, metadataTimelineTarget(false, account), key, seq, true); err != nil {
						return err
					}
				}
			}
		}
	}

	return nil
}

// markUnreplayedExecutionMetadata records where the order scan cannot tell
// whether an execution wrote caller account metadata or was skipped.
func markUnreplayedExecutionMetadata(items []*auditpb.AuditItem, orders []*raftcmdpb.Order, chainBound *chainBoundState) error {
	for i, order := range orders {
		if order == nil || order.GetLedgerScoped() == nil || i >= len(items) {
			continue
		}
		seq := items[i].GetLogSequence()
		if seq == 0 {
			continue
		}
		ls := order.GetLedgerScoped()
		apply := ls.GetApply()
		execution := apply.GetExecuteNumscript()
		if execution == nil || execution.GetReference() == "" ||
			!slices.Contains(apply.GetSkippableReasons(), commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT) {
			continue
		}
		for account, metadata := range execution.GetAccountMetadata() {
			for key := range metadata.GetValues() {
				identity := metadataTimelineKey{ledger: ls.GetLedger(), target: metadataTimelineTarget(false, account), key: key}
				if err := chainBound.observeUncertainMetadata(identity, seq); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// chainBoundState aggregates the audit-derived state the verifier consults
// to prove each per-reason skip is legitimate. Every entry is populated by
// collectExpectedSkippable during the audit chain scan — projections
// (LedgerLog) never influence any of these maps, so a tampered log cannot
// forge a false "underlying condition was true" answer.
//
//   - references: per-ledger first-seen sequence of every audit-bound
//     CreateTransactionOrder reference (regardless of outcome). Verifies the
//     "prior claim" replay for TRANSACTION_REFERENCE_CONFLICT.
//
//   - reverted: per-ledger first-seen sequence of every audit-bound
//     RevertTransactionOrder that produced a Success outcome (a successful
//     revert; skipped ALREADY_REVERTED reverts are also recorded because
//     they imply a prior success — see collectExpectedSkippable). Verifies
//     "was tx already reverted at seq X?" for TRANSACTION_ALREADY_REVERTED.
//
//   - metadata: per-(ledger, target, key) chronological list of state
//     transitions (SaveMetadata → exists=true, DeleteMetadata → exists=false).
//     The verifier queries "was the key absent just before seq X?" for
//     METADATA_NOT_FOUND via the last transition strictly before X.
//
//   - accountTypes: per-(ledger, name) chronological list of state
//     transitions (AddAccountType → exists=true, RemoveAccountType →
//     exists=false). Verifies presence/absence at seq for
//     ACCOUNT_TYPE_ALREADY_EXISTS / ACCOUNT_TYPE_NOT_FOUND.
type chainBoundState struct {
	// logEvidence indexes chain-verified orders needed during log replay.
	logEvidence auditLogEvidence
	references  map[string]map[string]uint64
	// referenceTxIDs mirrors references (ledger → reference → owning
	// transaction id) with the SAME first-claim-wins semantic, so the
	// verifier can re-derive and pin OrderSkipped.context["existingTransactionId"]
	// against audit-bound data. Every reference-claim source carries the
	// owning tx id: a replayed CreatedTransaction supplies it for a regular
	// create, while a mirror ingest supplies MirrorCreatedTransaction.transaction_id.
	// An id of 0 means "claim seen but owning tx id not derivable" — the
	// verifier stays permissive in that case. See finding EN-1356
	// existingTransactionId (invariant #8).
	referenceTxIDs map[string]map[string]uint64
	reverted       map[string]map[uint64]uint64
	metadata       map[string]map[string]map[string][]chainBoundMutation
	// Keys whose order-derived presence may have come from a skipped
	// ExecuteNumscript when replay could not establish its outcome.
	unreplayedExecutionMetadata map[metadataTimelineKey]uint64
	accountTypes                map[string]map[string][]chainBoundMutation
	// A skippable create can be provisionally counted before replay reveals
	// an earlier same-entry ExecuteNumscript reference claim. Only these
	// sequences need their transaction slot and metadata removed on a skip.
	speculativeCreateTxIDs map[uint64]struct{}
	// nextTxID mirrors LedgerBoundaries.NextTransactionId per ledger,
	// bumped on every SUCCESSFUL CreateTransactionOrder / RevertTransactionOrder
	// the chain scan replays (skipped orders don't consume a slot). Used
	// to derive the tx id an order's transaction-scoped metadata
	// (CreateTransaction.metadata, RevertTransaction.metadata) actually
	// targeted, so a later DeleteMetadata(target=<that tx id>) skip
	// check can see the presence. Only anchored when the ledger's
	// CreateLedger order was observed in the chain (see ledgerCreationSeen).
	nextTxID map[string]uint64
	// ledgerCreationSeen names ledgers whose CreateLedger order was
	// witnessed in the audit range — the guarantee that nextTxID is
	// anchored to the FSM's true counter. For ledgers absent from this
	// set, tx-scoped metadata mutations (CreateTransaction.metadata,
	// RevertTransaction.metadata) are NOT recorded (a fake tx id would
	// mismatch the client's DeleteMetadata target and either false-
	// positive or false-negative the skip check). History is permanent, so
	// every well-formed store has its ledgers in this set; a miss can only
	// come from a corrupt or truncated chain.
	ledgerCreationSeen map[string]struct{}
	// maxMirrorV2LogID is the audit-derived EXPECTED value of
	// LedgerBoundaries.last_mirror_v2_log_id per ledger: the highest audited
	// MirrorIngest.v2_log_id, from the live audit chain
	// (recordMirrorIngestMutations). compareMirrorV2LogID checks the stored
	// last_mirror_v2_log_id
	// for EQUALITY against this value and flags ANY divergence (both stored > and
	// stored <): the FSM enforces a contiguous applied prefix, so at rest the two
	// must be exactly equal. There is no at-or-below exemption (EN-1550).
	// skipMetadataTimeline and skipReferenceTimeline disable retaining O(N)
	// per-key metadata and reference timelines when the audit scan proved no
	// audited order opts into METADATA_NOT_FOUND or
	// TRANSACTION_REFERENCE_CONFLICT skips. Both default to false so direct
	// unit tests of chainBoundState observe full timelines.
	skipMetadataTimeline  bool
	skipReferenceTimeline bool
}

// chainBoundMutation records one presence-flip observed on the audit
// chain. Order-of-append matches order-of-seq (collectExpectedSkippable
// iterates items in seq order), so the last entry with seq < X gives the
// state as of X's predecessor.
type chainBoundMutation struct {
	seq    uint64
	exists bool
}

type metadataTimelineKey struct {
	ledger, target, key string
}

// newChainBoundState allocates the four maps with empty top-level entries;
// per-ledger sub-maps are added on demand as collectExpectedSkippable
// observes each ledger.
func newChainBoundState() *chainBoundState {
	return &chainBoundState{
		references:                  make(map[string]map[string]uint64),
		referenceTxIDs:              make(map[string]map[string]uint64),
		reverted:                    make(map[string]map[uint64]uint64),
		metadata:                    make(map[string]map[string]map[string][]chainBoundMutation),
		unreplayedExecutionMetadata: make(map[metadataTimelineKey]uint64),
		accountTypes:                make(map[string]map[string][]chainBoundMutation),
		speculativeCreateTxIDs:      make(map[uint64]struct{}),
		nextTxID:                    make(map[string]uint64),
		ledgerCreationSeen:          make(map[string]struct{}),
	}
}

// verifySavedMetadataAgainstAuditedOrder prevents the persisted log from
// serving as its own projection oracle. SaveMetadata and mirror SET_METADATA
// carry the complete emitted payload in their hash-bound serialized orders, so
// compare it before ReplayLedgerLog consumes the untrusted history row.
func verifySavedMetadataAgainstAuditedOrder(
	ledger string,
	seq uint64,
	payload *commonpb.LedgerLogPayload,
	order *raftcmdpb.LedgerScopedOrder,
	callback func(*servicepb.CheckStoreEvent),
) {
	// An authorised OrderSkipped is validated by verifySkippedOrder. It is the
	// only legitimate alternative to the SavedMetadata payload for an audited
	// metadata order that opted into a skippable failure.
	if payload.GetOrderSkipped() != nil {
		return
	}

	actual := payload.GetSavedMetadata()
	if ledger == order.GetLedger() && actual != nil && proto.Equal(actual, savedMetadataEvidence(order)) {
		return
	}

	callback(errorEvent(
		servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
		fmt.Sprintf("log %d SavedMetadata payload on ledger %q does not match the chain-bound metadata order for ledger %q", seq, ledger, order.GetLedger()),
		seq, ledger, "", "",
	))
}

// mutationStateWithWitness returns both the state at seq AND whether the
// audit range witnessed any mutation before seq. An empty timeline is
// authoritative absence: the audit chain covers the whole history.
func mutationStateWithWitness(muts []chainBoundMutation, seq uint64) (state, witnessed bool) {
	for _, v := range slices.Backward(muts) {
		if v.seq < seq {
			return v.exists, true
		}
	}

	return false, false
}

// expectedSkippableOrder captures the chain-verified fields the checker
// needs to confirm a LedgerLogPayload.OrderSkipped projection is legitimate:
// the audit-bound reasons whitelist (any skip must use one of these) plus
// the per-reason correlator the verifier compares against the projection's
// context map. Every field is derived from the chain-bound Order — a
// tampered LedgerLog projection cannot influence any of them.
//
// Each correlator is only populated when the containing LedgerAction is the
// natural producer of the corresponding reason (e.g. transactionID is set
// for a chain-bound RevertTransactionOrder, empty otherwise). The
// per-reason branches in verifySkippedOrder pick the field they need and
// ignore the others.
type expectedSkippableOrder struct {
	reasons []commonpb.ErrorReason
	ledger  string
	// TRANSACTION_REFERENCE_CONFLICT correlator: reference the order declared.
	reference string
	// TRANSACTION_ALREADY_REVERTED correlator: transaction id the revert
	// targeted (chain-bound Order.RevertTransaction.TransactionId).
	transactionID uint64
	// METADATA_NOT_FOUND correlator: same (target, key) tuple the sub-
	// processor stamps on ErrMetadataNotFound. metadataTarget is the RAW
	// client-facing string (compared against the projection's context);
	// metadataTargetIsTx preserves whether it was an account address or a
	// transaction id so the verifier can build the kind-namespaced
	// chainBound.metadata key (metadataTimelineTarget) that matches how the
	// seeding side keyed it — without it, account "123" and tx 123 alias
	// (finding checker.go:2685).
	metadataTarget     string
	metadataKey        string
	metadataTargetIsTx bool
	// ACCOUNT_TYPE_ALREADY_EXISTS / ACCOUNT_TYPE_NOT_FOUND correlator:
	// account type name from the AddAccountType / RemoveAccountType order.
	accountTypeName string
	// isAccountTypeOrder records whether the chain-bound order was an
	// AddAccountType / RemoveAccountType action, independent of whether the
	// name is empty. The verifier discriminates on THIS, not on
	// accountTypeName != "", so a legitimate skip on a degenerate empty name
	// (e.g. RemoveAccountType with name=="") is not misclassified as "not an
	// AccountType order" (finding checker.go:3472).
	isAccountTypeOrder bool
}

// collectExpectedSkippable populates expectedSkippable and the four
// chainBoundState maps from the chain-verified items of a successful
// audit entry. Every entry consumes item.SerializedOrder — a projection
// (LedgerLog) is never trusted, so a tampered log cannot poison the
// maps the verifier consults.
//
//   - expectedSkippable: per-log skippable_reasons whitelist + correlator
//     for orders that opted into skip. Each item maps to the log at
//     item.LogSequence, which buildAuditItems copies from the order's
//     fresh CreatedLog sequence. Always read this per-item field rather
//     than computing seq + i: buildAuditItems can leave gaps (e.g. an
//     order that produced no log carries LogSequence=0), so orders are
//     not guaranteed sequentially adjacent. Idempotency replays never
//     appear here — they return the frozen outcome without writing an
//     audit entry (see state.machine's `if replayed { return }`), so
//     every persisted item is a fresh apply.
//
//   - chainBound.references: per-ledger first-seen sequence of every
//     CreateTransactionOrder reference. Feeds the CONFLICT replay.
//
//   - chainBound.reverted: per-ledger first-seen sequence of every
//     RevertTransactionOrder (regardless of skip). Feeds the
//     ALREADY_REVERTED replay: "was the tx already reverted before seq?".
//     A skipped ALREADY_REVERTED revert implies a prior successful
//     revert by construction, so appending it here is safe — the
//     first-seen wins semantic keeps the earliest seq.
//
//   - chainBound.metadata / accountTypes: chronological presence-flip
//     lists (SetMetadata / AddAccountType → exists=true, Delete /
//     Remove → exists=false). Feeds the NOT_FOUND / ALREADY_EXISTS
//     replay. Conflating skipped-delete with successful-delete is safe
//     because a skipped-delete implies the key was already absent — the
//     transition it records is redundant but correct.
//
// It RETURNS the decoded orders, one element per item in `items` and nil where
// the bytes did not decode, so the callers that need the same orders — the signing
// fold in verifyAuditHashChain — do not decode the whole live audit range a second
// time. The result is returned rather than taken as an out-parameter so the many
// call sites that only want the fold keep working unchanged; a Go call used as a
// statement may discard its result.
func collectExpectedSkippable(
	items []*auditpb.AuditItem,
	minLogSeq, maxLogSeq uint64,
	expectedSkippable map[uint64]*expectedSkippableOrder,
	chainBound *chainBoundState,
) ([]*raftcmdpb.Order, error) {
	// Reconciliation only needs allocations from this entry's order scan.
	clear(chainBound.speculativeCreateTxIDs)
	// Parallel to `items` by index, which is what lets a caller pair an order back
	// to the item it came from — the filters below are per-item and each caller
	// applies its own, so a compacted slice would not line up.
	decoded := make([]*raftcmdpb.Order, len(items))

	// Legacy per-order idempotency (pre-f9ee1e829) could produce TWO items
	// carrying the SAME LogSequence WITHIN this entry's fresh [Min,Max]
	// range: two identical per-order requests sharing an idempotency key in
	// one proposal, where the first created log N + stored the key and the
	// second observed the key and emitted ReferenceSequence=N. Both items
	// then have LogSequence=N inside [Min,Max], so the range guard below
	// admits both. Folding N twice double-bumps nextTxID and duplicates the
	// metadata timeline for that log — a forged METADATA_NOT_FOUND on a
	// mis-attributed tx id would then slip through. Each fresh log must be
	// folded EXACTLY ONCE per entry, so track the sequences already folded
	// here and skip repeats. (Post-f9ee1e829 stores never persist such
	// duplicate-sequence items, so this set stays a singleton for them.)
	foldedLogSeqs := make(map[uint64]struct{}, len(items))

	for i, item := range items {
		order := &raftcmdpb.Order{}
		if err := order.UnmarshalVT(item.GetSerializedOrder()); err != nil {
			// An item that fails to unmarshal cannot tell us what its order
			// authorised; verifySkippedOrder will see no whitelist and
			// surface an INVALID_SKIP if a skip log claims this sequence.
			// decoded[i] stays nil, which is how a caller sees the same failure.
			continue
		}

		// Recorded before every filter below: the skips that follow are this
		// function's own concerns (failure-side items, legacy out-of-range
		// references, duplicate sequences), and a caller applying different
		// filters still needs the order.
		decoded[i] = order

		logSeq := item.GetLogSequence()
		if logSeq == 0 {
			// Failure-side audit items get LogSequence=0 (no log was
			// produced); they do not feed either output map.
			continue
		}

		// Upgrade-compat guard for LEGACY idempotency-replay items. Before
		// idempotency moved to per-batch keying (state commit f9ee1e829),
		// ProcessOrders emitted a per-order ReferenceSequence for an
		// idempotent replay, buildAuditItems persisted that referenced
		// sequence into AuditItem.LogSequence, and the success path STILL
		// wrote an audit entry. So an upgraded store can hold chain-verified
		// AuditItems whose LogSequence is a back-reference to a log created by
		// an EARLIER entry — NOT a fresh log of this entry. The original entry
		// already folded that order into nextTxID + the metadata timeline;
		// re-folding the replay reference here would double-count the counter
		// and re-seed the timeline, letting a forged METADATA_NOT_FOUND on the
		// real tx id slip through (post-f9ee1e829 stores never persist such
		// items, so this is dead for them — see the AuditItem.log_sequence
		// proto contract "Zero if the order was an idempotent replay").
		//
		// Discriminant: AuditSuccess.{Min,Max}LogSequence are computed ONLY
		// over freshly-created logs (IncrementNextSequenceID), never over
		// reference sequences — true in both the old and current processors.
		// So a fresh log of THIS entry always satisfies min <= logSeq <= max
		// (min is the first fresh seq, always > 0 when any fresh log exists),
		// while a legacy replay reference (to an earlier log) falls below min.
		// A pure-replay entry has min==max==0, so every nonzero logSeq is
		// > max and skipped. Fold each referenced log exactly once — at its
		// own originating entry — by skipping out-of-range items here.
		if logSeq < minLogSeq || logSeq > maxLogSeq {
			continue
		}

		// Fold each in-range log sequence exactly once per entry (see the
		// foldedLogSeqs comment above): a legacy dup-key replay item shares
		// LogSequence=N with the fresh apply of the same log, and re-folding
		// N would double-count nextTxID and duplicate the metadata timeline.
		if _, folded := foldedLogSeqs[logSeq]; folded {
			continue
		}
		foldedLogSeqs[logSeq] = struct{}{}

		ls := order.GetLedgerScoped()
		if ls == nil {
			continue
		}

		ledger := ls.GetLedger()

		apply := ls.GetApply()
		ct := apply.GetCreateTransaction()

		if hasSavedMetadataEvidence(ls) {
			if err := chainBound.logEvidence.record(replayPrefixSavedMetadataEvidence, logSeq, item.GetSerializedOrder()); err != nil {
				return decoded, err
			}
		}

		// Track chain-bound reference claims on this ledger, not just
		// the ones from orders that opted into skip. CreateTransaction
		// and MirrorIngest reveal their claims in the order; ExecuteNumscript
		// claims are confirmed from replayed CreatedTransaction logs later.
		// The order-derived claimants are:
		//   - LedgerApplyOrder_CreateTransaction (regular path)
		//   - LedgerScopedOrder_MirrorIngest carrying a
		//     MirrorCreatedTransaction (mirror ingestion after a mirror
		//     promotion replays the source ledger's reference claims)
		// processMirrorCreatedTransaction calls PutTransactionReference
		// the same way processCreateTransaction does, so the verifier
		// would otherwise false-positive on a legitimate skip that
		// conflicts with a mirror-ingested reference.
		if !chainBound.skipReferenceTimeline {
			if ref := ct.GetReference(); ref != "" {
				if err := chainBound.observeClaim(ledger, ref, logSeq); err != nil {
					return decoded, err
				}
			}
		}

		if mi := ls.GetMirrorIngest(); mi != nil {
			if err := recordMirrorIngestMutations(mi.GetEntry(), ledger, logSeq, chainBound); err != nil {
				return decoded, err
			}
		}

		// Audit-derived state timelines for the non-CreateTransaction
		// reasons. Recorded from serialized_order regardless of whether
		// the emitting order opted into skip — a later skip on the same
		// key/id needs the full prior history to answer "was the
		// underlying condition true?".
		if err := recordChainBoundMutations(ls, ledger, logSeq, chainBound); err != nil {
			return decoded, err
		}

		if len(apply.GetSkippableReasons()) == 0 {
			continue
		}

		if err := chainBound.logEvidence.record(replayPrefixSkipEvidence, logSeq, item.GetSerializedOrder()); err != nil {
			return decoded, err
		}
		if expectedSkippable != nil {
			expectedSkippable[logSeq] = skippableEvidence(ls)
		}
	}

	return decoded, nil
}

func skippableEvidence(ls *raftcmdpb.LedgerScopedOrder) *expectedSkippableOrder {
	apply := ls.GetApply()
	ct := apply.GetCreateTransaction()
	exp := &expectedSkippableOrder{
		reasons: apply.GetSkippableReasons(),
		ledger:  ls.GetLedger(),
	}

	if ct != nil {
		exp.reference = ct.GetReference()
	} else if execution := apply.GetExecuteNumscript(); execution != nil {
		exp.reference = execution.GetReference()
	}

	// Per-order correlators for the non-CreateTransaction skip
	// branches. Each is populated only when the chain-bound apply
	// payload matches the natural producer of that reason — the
	// verifier's switch picks the field it needs and ignores the
	// others.
	if rt := apply.GetRevertTransaction(); rt != nil {
		exp.transactionID = rt.GetTransactionId()
	}

	if dm := apply.GetDeleteMetadata(); dm != nil {
		exp.metadataKey = dm.GetKey()
		exp.metadataTarget = formatTargetForSkipContext(dm.GetTarget())
		_, exp.metadataTargetIsTx = dm.GetTarget().GetTarget().(*commonpb.Target_TransactionId)
	}

	if aa := apply.GetAddAccountType(); aa != nil {
		exp.isAccountTypeOrder = true
		exp.accountTypeName = aa.GetAccountType().GetName()
	}

	if ra := apply.GetRemoveAccountType(); ra != nil {
		exp.isAccountTypeOrder = true
		exp.accountTypeName = ra.GetName()
	}

	return exp
}

// recordChainBoundMutations extracts every state transition from the
// chain-bound LedgerScoped order and appends it to the matching
// chainBoundState timeline. Only orders that mutate presence/absence
// for currently-annotated skip reasons surface here:
//
//   - CreateLedgerOrder.account_types → chainBound.accountTypes
//     (exists=true) seeded at ledger creation. Without this seed a
//     later skippable AddAccountType of an initial type would falsely
//     surface INVALID_SKIP (the timeline would look empty).
//
//   - RevertTransactionOrder → chainBound.reverted (first-seen wins).
//     Recorded for every occurrence — a skipped ALREADY_REVERTED revert
//     implies a prior successful revert, so its recorded seq is either
//     the first (which is correct) or a later occurrence that
//     first-seen-wins correctly ignores.
//
//   - SetMetadata / SaveMetadata → chainBound.metadata (exists=true).
//     Multi-key SetMetadata expands into one mutation per key.
//
//   - CreateTransactionOrder.account_metadata → chainBound.metadata
//     (exists=true) per (account, key). Client-provided values set
//     account metadata just like an explicit SetMetadata; NOT tracking
//     them lets a later skippable DeleteMetadata on that key falsely
//     pass the "absent" check.
//
//   - DeleteMetadata → chainBound.metadata (exists=false).
//
//   - AddAccountType → chainBound.accountTypes (exists=true).
//
//   - RemoveAccountType → chainBound.accountTypes (exists=false).
//
//   - CreateTransaction.metadata is seeded into chainBound.metadata by
//     reconcileReplayedChainBound from the replayed CreatedTransaction's
//     authoritative ID. It is intentionally not recorded from this order
//     fold, whose nextTxID allocation cannot identify metadata-only creates.
//
//   - RevertTransaction.metadata → chainBound.metadata (exists=true)
//     at target=<newly-allocated revert tx id>. The revert produces a
//     NEW transaction (the inverse posting); metadata on the order
//     targets that new tx, not the original one being reverted.
//     Skipped RevertTransactions (via chain-bound prior revert of
//     the same tx) do NOT consume a slot.
//
// All other order shapes are inert.
func recordChainBoundMutations(
	ls *raftcmdpb.LedgerScopedOrder,
	ledger string,
	logSeq uint64,
	chainBound *chainBoundState,
) error {
	if ls == nil || ledger == "" {
		return nil
	}

	if cl := ls.GetCreateLedger(); cl != nil {
		// Initial FSM counter: LedgerBoundaries.NextTransactionId = 1.
		// Only anchor when the ledger's counter has not yet been seeded —
		// a rebuild that replays chain items in-order sees CreateLedger
		// once per ledger. Also mark the ledger as "creation seen" so
		// downstream tx-scoped metadata recording knows the counter is
		// anchored (without this flag, a defaulted nextTxID=1 could produce
		// wrong tx-id attribution — see finding cf7f890b).
		if err := chainBound.observeLedgerCreation(ledger); err != nil {
			return err
		}

		for name := range cl.GetAccountTypes() {
			if name != "" {
				if err := chainBound.appendAccountType(ledger, name, logSeq, true); err != nil {
					return err
				}
			}
		}
	}

	apply := ls.GetApply()
	if apply == nil {
		return nil
	}

	if !chainBound.skipMetadataTimeline {
		if am := apply.GetAddMetadata(); am != nil {
			target := metadataTimelineTargetFromProto(am.GetTarget())
			if target != "" {
				for key := range am.GetMetadata() {
					if err := chainBound.appendMetadata(ledger, target, key, logSeq, true); err != nil {
						return err
					}
				}
			}
		}

		if dm := apply.GetDeleteMetadata(); dm != nil {
			target := metadataTimelineTargetFromProto(dm.GetTarget())
			key := dm.GetKey()
			if target != "" && key != "" {
				if err := chainBound.appendMetadata(ledger, target, key, logSeq, false); err != nil {
					return err
				}
			}
		}
	}

	if ct := apply.GetCreateTransaction(); ct != nil {
		// Chain-bound tx id derivation: if the reference was already
		// claimed at an earlier live seq, this order would be skipped
		// by TRANSACTION_REFERENCE_CONFLICT and the counter is NOT
		// bumped. Otherwise the order succeeds and takes the current
		// slot.
		//
		// A skipped CreateTransaction never reaches FSM state — the
		// sub-processor returns ErrTransactionReferenceConflict BEFORE
		// applying ANY of its writes (see processor_transaction.go), so
		// neither its account_metadata NOR its tx-scoped metadata land.
		// Recording either regardless of skip state would fabricate a
		// prior presence and false-positive a later legitimate
		// DeleteMetadata(METADATA_NOT_FOUND) skip on the same key. Both
		// records are therefore gated on the same skip predicate.
		//
		// The skip-uncertain gate ONLY applies when the order
		// actually whitelisted TRANSACTION_REFERENCE_CONFLICT. A create that
		// did NOT whitelist conflict can never be converted to an
		// OrderSkipped — if it hit a prior claim the FSM HARD-FAILS
		// (ErrTransactionReferenceConflict), producing a failure audit entry
		// with no success item (LogSequence=0), which never reaches this
		// seeding code. So a non-conflict-whitelisted create present in a
		// success item PROVABLY applied; suppressing its account_metadata
		// would drop a real presence and let a later forged
		// METADATA_NOT_FOUND slip through (finding checker.go:2295). Gate the
		// suppression on conflict-whitelist membership.
		conflictSkippable := slices.Contains(apply.GetSkippableReasons(), commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT)
		createApplied := true
		if conflictSkippable && ct.GetReference() != "" {
			first, claimed, err := chainBound.referenceClaim(ledger, ct.GetReference())
			if err != nil {
				return err
			}
			anchored, err := chainBound.ledgerCreationWitnessed(ledger)
			if err != nil {
				return err
			}
			// A prior claim forces a skip. With no prior claim, lack of a
			// ledger creation witness leaves application uncertain.
			createApplied = anchored && (!claimed || first >= logSeq)
		}
		if createApplied {
			// account_metadata targets are known independently of the
			// FSM-allocated tx id, so they don't need the anchored-ledger
			// gate the tx-scoped block below applies — but they DO require
			// the order to have PROVABLY applied (finding checker.go:2205 —
			// seeding an unconfirmed create's account_metadata as present
			// would false-positive a later legitimate METADATA_NOT_FOUND
			// skip on that key).
			if !chainBound.skipMetadataTimeline {
				for account, mm := range ct.GetAccountMetadata() {
					if account == "" {
						continue
					}

					for key := range mm.GetValues() {
						if err := chainBound.appendMetadata(ledger, metadataTimelineTarget(false, account), key, logSeq, true); err != nil {
							return err
						}
					}
				}
			}

			_, err := allocateChainBoundTxID(ledger, chainBound)
			if err != nil {
				return err
			}
			if conflictSkippable {
				chainBound.speculativeCreateTxIDs[logSeq] = struct{}{}
			}
		}
	}

	if execution := apply.GetExecuteNumscript(); execution != nil {
		// Speculative writes are removed by replay reconciliation if skipped.
		if !chainBound.skipMetadataTimeline {
			for account, mm := range execution.GetAccountMetadata() {
				for key := range mm.GetValues() {
					if err := chainBound.appendMetadata(ledger, metadataTimelineTarget(false, account), key, logSeq, true); err != nil {
						return err
					}
				}
			}
		}
		// The order does not reveal whether the script emitted postings. The
		// replayed log reconciles the speculative slot for metadata-only output.
		if _, err := allocateChainBoundTxID(ledger, chainBound); err != nil {
			return err
		}
	}

	if rt := apply.GetRevertTransaction(); rt != nil {
		_, alreadyReverted, err := chainBound.firstRevert(ledger, rt.GetTransactionId())
		if err != nil {
			return err
		}
		if rt.GetTransactionId() == 0 || !alreadyReverted {
			// The revert creates a NEW tx (with the inverse
			// postings); RevertTransactionOrder.metadata targets that
			// new tx. Chain-bound.reverted is bumped WITH the
			// ORIGINAL tx id (first-revert-wins), separately from
			// counter allocation.
			if err := chainBound.observeRevert(ledger, rt.GetTransactionId(), logSeq); err != nil {
				return err
			}

			_, err := allocateChainBoundTxID(ledger, chainBound)
			if err != nil {
				return err
			}
		}
	}

	if aa := apply.GetAddAccountType(); aa != nil {
		if name := aa.GetAccountType().GetName(); name != "" {
			if err := chainBound.appendAccountType(ledger, name, logSeq, true); err != nil {
				return err
			}
		}
	}

	if ra := apply.GetRemoveAccountType(); ra != nil {
		if name := ra.GetName(); name != "" {
			if err := chainBound.appendAccountType(ledger, name, logSeq, false); err != nil {
				return err
			}
		}
	}

	return nil
}

// allocateChainBoundTxID mirrors the FSM's boundary bump: returns the
// current nextTxID for the ledger, then increments. Auto-initialises to
// 1 (matching CreateLedger's initial value) when the ledger's counter
// has not been seeded yet.
func allocateChainBoundTxID(ledger string, chainBound *chainBoundState) (uint64, error) {
	current, seen, err := chainBound.nextTransaction(ledger)
	if err != nil {
		return 0, err
	}
	if !seen {
		current = 1
	}

	next, sequenceErr := domain.CheckedNextSequence(current, domain.SequenceCounterTransactionID)
	if sequenceErr != nil {
		return 0, sequenceErr
	}
	if err := chainBound.setNextTransaction(ledger, next); err != nil {
		return 0, err
	}

	return current, nil
}

// recordMirrorIngestMutations mirrors recordChainBoundMutations for the
// MirrorLogEntry variants that surface AFTER a mirror-mode promotion.
// Mirror-ingested entries replay the source ledger's state changes on
// this ledger, so a later skippable order on the same target/tx must
// see them in the chain-bound state:
//
//   - MirrorRevertedTransaction → chainBound.reverted (first-seen wins).
//     Fixes the false-positive where a promoted ledger's later
//     RevertTransaction with ALREADY_REVERTED opt-in couldn't find its
//     prior mirror-ingested revert.
//
//   - MirrorSavedMetadata → chainBound.metadata (exists=true).
//     Multi-key save expands into one mutation per key. Mirror-ingested
//     metadata is a real presence; a later skippable DeleteMetadata
//     must see it to answer "was absent" correctly.
//
//   - MirrorDeletedMetadata → chainBound.metadata (exists=false).
//
//   - MirrorCreatedTransaction → chainBound.metadata (exists=true) for
//     both the account_metadata keys and the tx-scoped metadata keys the
//     mirrored transaction carries. processMirrorCreatedTransaction applies
//     BOTH (TransactionState.Metadata + AccountMetadata().Put), so a later
//     skippable DeleteMetadata on any of those keys must see them present.
//     Unlike a live CreateTransaction, the tx id is carried on the entry
//     (MirrorCreatedTransaction.transaction_id) rather than allocated from
//     the chain-bound counter, so the tx-scoped target is reliable even on
//     an unanchored ledger — no anchoring gate.
func recordMirrorIngestMutations(
	entry *raftcmdpb.MirrorLogEntry,
	ledger string,
	logSeq uint64,
	chainBound *chainBoundState,
) error {
	if entry == nil {
		return nil
	}

	// Track the highest audited source v2_log_id per ledger (any ingest kind
	// carries it on the wrapping MirrorLogEntry). compareMirrorV2LogID bounds
	// the stored LedgerBoundaries.last_mirror_v2_log_id against this max.
	if err := chainBound.observeMirrorHighWater(ledger, entry.GetV2LogId()); err != nil {
		return err
	}

	if mct := entry.GetCreatedTransaction(); mct != nil {
		if !chainBound.skipReferenceTimeline {
			if ref := mct.GetReference(); ref != "" {
				if err := chainBound.observeClaim(ledger, ref, logSeq); err != nil {
					return err
				}
				// Mirror ingestion preserves the source ledger's tx id, so the
				// owning tx id for a mirror-claimed reference is carried on the
				// entry — record it for existingTransactionId verification.
				if err := chainBound.observeOwner(ledger, ref, mct.GetTransactionId()); err != nil {
					return err
				}
			}
		}

		// account_metadata: applied by processMirrorCreatedTransaction via
		// AccountMetadata().Put — seed each (account, key) as present so a
		// later forged METADATA_NOT_FOUND skip on a mirror-applied key is
		// caught by the live presence witness (invariant #8).
		if !chainBound.skipMetadataTimeline {
			for account, mm := range mct.GetAccountMetadata() {
				if account == "" {
					continue
				}

				for key := range mm.GetValues() {
					if err := chainBound.appendMetadata(ledger, metadataTimelineTarget(false, account), key, logSeq, true); err != nil {
						return err
					}
				}
			}

			// tx-scoped metadata: applied by processMirrorCreatedTransaction via
			// TransactionState.Metadata. The target is the entry-carried tx id
			// (not the chain-bound counter), so it is reliable regardless of
			// ledger anchoring.
			if txID := mct.GetTransactionId(); txID != 0 {
				target := metadataTimelineTarget(true, strconv.FormatUint(txID, 10))
				for key := range mct.GetMetadata() {
					if key == "" {
						continue
					}

					if err := chainBound.appendMetadata(ledger, target, key, logSeq, true); err != nil {
						return err
					}
				}
			}
		}
	}

	if mrt := entry.GetRevertedTransaction(); mrt != nil {
		if err := chainBound.observeRevert(ledger, mrt.GetRevertedTransactionId(), logSeq); err != nil {
			return err
		}
	}

	if !chainBound.skipMetadataTimeline {
		if msm := entry.GetSavedMetadata(); msm != nil {
			target := metadataTimelineTargetFromProto(msm.GetTarget())
			if target != "" {
				for key := range msm.GetMetadata() {
					if err := chainBound.appendMetadata(ledger, target, key, logSeq, true); err != nil {
						return err
					}
				}
			}
		}

		if mdm := entry.GetDeletedMetadata(); mdm != nil {
			target := metadataTimelineTargetFromProto(mdm.GetTarget())
			key := mdm.GetKey()
			if target != "" && key != "" {
				if err := chainBound.appendMetadata(ledger, target, key, logSeq, false); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

// rememberFirstRevert records the FIRST chain-bound revert of a tx —
// second and later occurrences are ignored so verifySkippedOrder's
// "firstRevertSeq < seq" query answers "was tx already reverted before
// seq". This mirrors rememberReferenceClaim's first-claim-wins.
func rememberFirstRevert(
	reverted map[string]map[uint64]uint64,
	ledger string,
	txID uint64,
	logSeq uint64,
) {
	if txID == 0 {
		return
	}

	per, ok := reverted[ledger]
	if !ok {
		per = make(map[uint64]uint64)
		reverted[ledger] = per
	}

	if _, seen := per[txID]; seen {
		return
	}

	per[txID] = logSeq
}

func (s *chainBoundState) removeInMemoryMetadata(ledger, target, key string, seq uint64) {
	mutations := s.metadata[ledger][target][key]
	s.metadata[ledger][target][key] = slices.DeleteFunc(mutations, func(m chainBoundMutation) bool {
		return m.seq == seq
	})
}

// appendMetadataMutation appends a presence-flip to the per-(ledger,
// target, key) chronological list. Replay-derived mutations can be inserted
// after order-fold mutations from the same proposal, so keep the slice sorted
// at insertion time; the verifier's backward scan then finds the latest
// transition strictly before the skip sequence without rescanning history.
func appendMetadataMutation(
	metadata map[string]map[string]map[string][]chainBoundMutation,
	ledger, target, key string,
	logSeq uint64,
	exists bool,
) {
	perLedger, ok := metadata[ledger]
	if !ok {
		perLedger = make(map[string]map[string][]chainBoundMutation)
		metadata[ledger] = perLedger
	}

	perTarget, ok := perLedger[target]
	if !ok {
		perTarget = make(map[string][]chainBoundMutation)
		perLedger[target] = perTarget
	}

	mutations := perTarget[key]
	mutation := chainBoundMutation{seq: logSeq, exists: exists}
	if len(mutations) == 0 || mutations[len(mutations)-1].seq <= logSeq {
		perTarget[key] = append(mutations, mutation)

		return
	}

	index := sort.Search(len(mutations), func(i int) bool {
		return mutations[i].seq > logSeq
	})
	mutations = append(mutations, chainBoundMutation{})
	copy(mutations[index+1:], mutations[index:])
	mutations[index] = mutation
	perTarget[key] = mutations
}

// appendAccountTypeMutation is appendMetadataMutation's account-type
// twin (one dimension less: no target).
func appendAccountTypeMutation(
	accountTypes map[string]map[string][]chainBoundMutation,
	ledger, name string,
	logSeq uint64,
	exists bool,
) {
	perLedger, ok := accountTypes[ledger]
	if !ok {
		perLedger = make(map[string][]chainBoundMutation)
		accountTypes[ledger] = perLedger
	}

	perLedger[name] = append(perLedger[name], chainBoundMutation{seq: logSeq, exists: exists})
}

// formatTargetForSkipContext mirrors the string ErrMetadataNotFound stamps
// into its FailureDetails() fields["target"] — account targets carry the raw address,
// transaction targets carry the id as a decimal string. Kept in lockstep
// with the sub-processor's formatting so the checker's context-tampering
// check compares apples-to-apples.
func formatTargetForSkipContext(target *commonpb.Target) string {
	switch t := target.GetTarget().(type) {
	case *commonpb.Target_Account:
		return t.Account.GetAddr()
	case *commonpb.Target_TransactionId:
		return strconv.FormatUint(t.TransactionId, 10)
	default:
		return ""
	}
}

// metadataTimelineTarget namespaces a metadata target by its KIND (account
// address vs transaction id) before it is used as a key into
// chainBound.metadata. formatTargetForSkipContext (and the FSM's own
// stamping) collapse an account named "123" and transaction id 123 to the
// same decimal string; keying the mutation timeline off that bare string
// would alias the two, so a Set on tx 123 could reject a legitimate account
// "123" METADATA_NOT_FOUND skip (and vice versa) — finding checker.go:2685.
// The kind is always known structurally at each seeding site and is carried
// on expectedSkippableOrder.metadataTargetIsTx for the verifier lookup, so the
// same key is produced on both sides. The prefixes never collide with a raw
// target because they are constant-namespaced ("tx:"/"acct:").
func metadataTimelineTarget(isTx bool, target string) string {
	if isTx {
		return "tx:" + target
	}

	return "acct:" + target
}

// metadataTimelineTargetFromProto is metadataTimelineTarget for a
// *commonpb.Target whose kind lives in the oneof (AddMetadata / DeleteMetadata
// / mirror Saved/Deleted metadata). Returns "" when the target is unset so
// callers keep their existing empty-target guard.
func metadataTimelineTargetFromProto(target *commonpb.Target) string {
	switch t := target.GetTarget().(type) {
	case *commonpb.Target_Account:
		return metadataTimelineTarget(false, t.Account.GetAddr())
	case *commonpb.Target_TransactionId:
		return metadataTimelineTarget(true, strconv.FormatUint(t.TransactionId, 10))
	default:
		return ""
	}
}

// rememberReferenceClaim retains the earliest chain-bound log sequence for a
// (ledger, reference) pair. Replay-confirmed ExecuteNumscript claims are folded
// after all orders in their batch, so insertion order need not be log order.
func rememberReferenceClaim(
	chainBoundReferences map[string]map[string]uint64,
	ledger, reference string,
	logSeq uint64,
) {
	if ledger == "" || reference == "" {
		return
	}

	perLedger := chainBoundReferences[ledger]
	if perLedger == nil {
		perLedger = make(map[string]uint64)
		chainBoundReferences[ledger] = perLedger
	}

	if first, claimed := perLedger[reference]; claimed && first <= logSeq {
		return
	}

	perLedger[reference] = logSeq
}

// rememberReferenceTxID records the owning transaction id of the FIRST
// successful claim of a reference (ledger → reference → txID), mirroring
// rememberReferenceClaim's first-claim-wins semantic. Only successful
// claimants call this (a skipped CreateTransaction consumes no tx slot),
// so the recorded id is the transaction that actually owns the reference
// and is therefore the value a later TRANSACTION_REFERENCE_CONFLICT skip
// surfaces as context["existingTransactionId"]. A txID of 0 is treated as
// "not derivable" and not recorded — the verifier stays permissive rather
// than pinning a bogus id.
func rememberReferenceTxID(
	chainBoundReferenceTxIDs map[string]map[string]uint64,
	ledger, reference string,
	txID uint64,
) {
	if ledger == "" || reference == "" || txID == 0 {
		return
	}

	perLedger := chainBoundReferenceTxIDs[ledger]
	if perLedger == nil {
		perLedger = make(map[string]uint64)
		chainBoundReferenceTxIDs[ledger] = perLedger
	}

	if _, claimed := perLedger[reference]; claimed {
		return
	}

	perLedger[reference] = txID
}

// verifySkippedOrder flags an OrderSkippedLog projection whose reason was
// not authorised by the chain-bound Order.skippable_reasons whitelist (or
// is a structural KindInternal reason — defense in depth mirroring the
// gate in matchOrderSkip). It then replays the reason-specific condition
// against the AUDIT chain (not the LedgerLog projection) so a tampered
// CreatedTransaction log cannot forge a "prior claim" for a fake skip.
//
// chainBoundReferences was built in verifyAuditHashChain from
// chain-verified `serialized_order` payloads, so any reference appearing
// in it was the subject of a real audit-bound write at the recorded
// sequence.
func verifySkippedOrder(
	ledger string,
	seq uint64,
	payload *commonpb.LedgerLogPayload,
	expectedSkippable map[uint64]*expectedSkippableOrder,
	chainBound *chainBoundState,
	callback func(*servicepb.CheckStoreEvent),
) error {
	skipped, ok := payload.GetPayload().(*commonpb.LedgerLogPayload_OrderSkipped)
	if !ok {
		// The projection at `seq` is NOT an OrderSkippedLog. The elision
		// check (inverse direction) is dispatched at the outer log
		// iteration scope by dispatchElisionCheck so it also fires for
		// tampered projections that never reach this well-formed Apply-log
		// path (non-Apply payload, nil Apply.Log, nil Data). Return
		// silently here — the outer dispatch owns the alert.
		return nil
	}

	if skipped.OrderSkipped == nil {
		// OrderSkipped oneof is set but the inner OrderSkippedLog is nil.
		// dispatchElisionCheck classifies "oneof set" as a valid skip
		// projection and defers to this forward verifier, so a silent
		// return here would let a malformed skip evade both checks. Flag
		// it directly as invalid — a legitimate skip always carries a
		// populated inner message (assignSkipLogIDAndDate + reason).
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q sets the OrderSkipped oneof but the inner OrderSkippedLog message is nil", seq, ledger),
			seq, ledger, "", "",
		))

		return nil
	}

	reason := skipped.OrderSkipped.GetReason()
	_, detailsErr := domain.FailureFactsFromDetails(skipped.OrderSkipped.GetDetails())
	if detailsErr != nil {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records invalid structured skip failure on ledger %q: %v", seq, ledger, detailsErr),
			seq, ledger, "", "",
		))

		return nil
	}

	if reason == commonpb.ErrorReason_ERROR_REASON_UNSPECIFIED {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection with UNSPECIFIED reason in ledger %q", seq, ledger),
			seq, ledger, "", "",
		))

		return nil
	}

	if domain.KindForReason(reason) == domain.KindInternal {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection with KindInternal reason %s in ledger %q (structural failures must never skip)", seq, reason, ledger),
			seq, ledger, "", "",
		))

		return nil
	}

	expected, ok := expectedSkippable[seq]
	if !ok {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection (reason %s) but the originating order did not authorise any skippable reason", seq, reason),
			seq, ledger, "", "",
		))

		return nil
	}

	if !slices.Contains(expected.reasons, reason) {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection with reason %s that is not in the originating order's skippable_reasons whitelist", seq, reason),
			seq, ledger, "", "",
		))

		return nil
	}

	// Ledger-envelope pinning: catch a tampered ApplyLedgerLog envelope
	// that transplants a skip from its chain-bound ledger onto a
	// different one. LogSequence is proposal-global, so exactly one
	// chain-bound order sits at this seq — a projection claiming a
	// different ledger identifies the tampering directly. Kept before
	// the per-reason switch so every reason inherits the check, not
	// just CONFLICT.
	if expected.ledger != ledger {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records OrderSkipped on ledger %q but the chain-bound order targets ledger %q", seq, ledger, expected.ledger),
			seq, ledger, "", "",
		))

		return nil
	}

	// Reason-specific replay: confirm the underlying condition was
	// plausible at this sequence given the chain-bound order.
	//
	// Fail-closed: every whitelisted reason MUST have an explicit case
	// here. Adding a reason to admission's allowedSkippableReasons (see
	// internal/application/admission/skippable.go) without also adding a
	// case below would let a projection sail through with only the
	// whitelist-membership check — the underlying condition would never
	// be replayed against the audit chain. The `default` branch is the
	// tripwire.
	switch reason {
	case commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT:
		// Empty reference means the original order had no reference set —
		// TRANSACTION_REFERENCE_CONFLICT is structurally impossible.
		if expected.reference == "" {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_REFERENCE_CONFLICT skip but the audited order on ledger %q has no reference set", seq, ledger),
				seq, ledger, "", "",
			))

			return nil
		}

		// Verify the persisted OrderSkipped.context fields against the
		// chain-bound order BEFORE the reference-claim lookup. Both
		// `reference` and `ledger` come from expected (chain-bound), so
		// their check is independent of the claim lookup below — a
		// tampered context is caught even when the claim check passes.
		//
		// The context surfaces to clients via the REST response and gRPC
		// log payload, so tampering only the context (without flipping
		// the reason or rewriting an unrelated log) would otherwise pass
		// Check() with no other tripwire — the LedgerLog projection is
		// not hash-bound.
		//
		// ErrTransactionReferenceConflict.FailureDetails() always writes both
		// `ledger` and `reference`; when the FSM detected the collision it
		// also writes `existingTransactionId`. All three are re-derivable
		// from audit-bound data (existingTransactionId via the owning tx id
		// the checker recorded when it replayed the first successful claim —
		// see chainBound.referenceTxIDs), so all three are pinned. Missing
		// or mismatched values are tampering — the LedgerLog projection is
		// not hash-bound, so the checker is the only guard for these
		// client-facing fields (invariant #8).
		ctx := skipped.OrderSkipped.GetFacts()

		if got := ctx["reference"]; got != expected.reference {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_REFERENCE_CONFLICT skip with context.reference=%q but the chain-bound order references %q", seq, got, expected.reference),
				seq, ledger, "", "",
			))

			return nil
		}

		if got := ctx["ledger"]; got != expected.ledger {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_REFERENCE_CONFLICT skip with context.ledger=%q but the chain-bound order targets ledger %q", seq, got, expected.ledger),
				seq, ledger, "", "",
			))

			return nil
		}

		// Pin context["existingTransactionId"] against the owning tx id the
		// checker recorded for the first successful claim of this reference
		// (chainBound.referenceTxIDs, populated from replayed CreatedTransaction
		// data or mirror ingestion). A tamperer who rewrites this field to
		// misattribute the conflicting transaction is caught here. Stays
		// permissive only when the owning id is not derivable (ownerTxID==0).
		ownerTxID, err := chainBound.referenceOwner(ledger, expected.reference)
		if err != nil {
			return err
		}
		if ownerTxID != 0 {
			want := strconv.FormatUint(ownerTxID, 10)
			// Only enforce when the projection actually carries the field —
			// ErrTransactionReferenceConflict omits it when the FSM could not
			// resolve the owner (ExistingTransactionID==0), so an absent
			// field is not tampering.
			//
			// Accepted limitation (invariant #8, non-integrity-affecting): a
			// tamperer who DELETES existingTransactionId from a stored skip log
			// is not caught, because absence is indistinguishable from the FSM
			// legitimately omitting it. Requiring presence when ownerTxID!=0
			// would false-positive on the legitimate-omission case (the
			// checker's replayed owner can differ from the FSM's apply-time
			// view). The field is client-facing but informational only — it
			// misattributes which tx owns a conflicting reference, with no
			// balance/chain-integrity impact — so we validate-if-present and
			// document the absent case as accepted rather than reject it.
			if got, present := ctx["existingTransactionId"]; present && got != want {
				callback(errorEvent(
					servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
					fmt.Sprintf("log %d records TRANSACTION_REFERENCE_CONFLICT skip with context.existingTransactionId=%q but the reference %q on ledger %q is owned by transaction %s", seq, got, expected.reference, ledger, want),
					seq, ledger, "", "",
				))

				return nil
			}
		}

		// Look up the reference in the audit-derived map. firstSeenSeq is
		// strictly less than seq because chainBound.references only retains
		// the first claim for each reference (re-claims on the same ref
		// later — including the very order producing this skip log — do
		// not move it).
		firstSeenSeq, claimed, err := chainBound.referenceClaim(ledger, expected.reference)
		if err != nil {
			return err
		}
		if !claimed || firstSeenSeq >= seq {
			// No earlier claim in the audit range: the audit chain covers the
			// whole history, so a missing claim proves fabrication.

			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_REFERENCE_CONFLICT skip but reference %q was not claimed on ledger %q before this sequence", seq, expected.reference, ledger),
				seq, ledger, "", "",
			))

			return nil
		}

	case commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED:
		// Chain-bound Order was a RevertTransactionOrder targeting
		// transactionID. Two-layer verification:
		//
		//   1. context["transactionId"] == chain-bound tx id (closes the
		//      correlator-tampering vector — projection swapped to a
		//      different tx to lie to clients).
		//
		//   2. chainBound.reverted[ledger][txID] < seq (closes the
		//      log-only tampering vector — projection swapped from a
		//      genuine successful revert to a fabricated skip). The
		//      chainBound.reverted map records the first successful
		//      revert of each tx from the chain's serialized_order, so
		//      a "skip because already reverted" is only legitimate
		//      when a strictly-earlier revert exists.
		if expected.transactionID == 0 {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_ALREADY_REVERTED skip but the audited order on ledger %q is not a RevertTransactionOrder", seq, ledger),
				seq, ledger, "", "",
			))

			return nil
		}

		ctx := skipped.OrderSkipped.GetFacts()
		want := strconv.FormatUint(expected.transactionID, 10)
		if got := ctx["transactionId"]; got != want {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_ALREADY_REVERTED skip with context.transactionId=%q but the chain-bound order targets %s", seq, got, want),
				seq, ledger, "", "",
			))

			return nil
		}

		firstRevertSeq, seen, err := chainBound.firstRevert(ledger, expected.transactionID)
		if err != nil {
			return err
		}
		if !seen || firstRevertSeq >= seq {
			// No earlier successful revert in the audit range: the chain
			// covers the whole history, so the skip is fabricated.

			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_ALREADY_REVERTED skip but tx %d was not reverted on ledger %q before this sequence", seq, expected.transactionID, ledger),
				seq, ledger, "", "",
			))

			return nil
		}

	case commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND:
		// Chain-bound Order was a DeleteMetadataOrder with (target, key).
		// Two-layer verification:
		//
		//   1. context["target"] + context["key"] match chain-bound
		//      values (correlator-tampering vector).
		//
		//   2. mutationStateWithWitness(chainBound.metadata[l][t][k], seq)
		//      shows the key was actually absent just before seq.
		//      Closes the log-only tampering vector where the projection
		//      was swapped from a genuine successful delete to a
		//      fabricated skip. The metadata timeline is built from
		//      serialized_order SetMetadata / DeleteMetadata mutations,
		//      so a tampered log cannot influence it.
		if expected.metadataKey == "" {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records METADATA_NOT_FOUND skip but the audited order on ledger %q is not a DeleteMetadataOrder", seq, ledger),
				seq, ledger, "", "",
			))

			return nil
		}

		ctx := skipped.OrderSkipped.GetFacts()
		if got := ctx["key"]; got != expected.metadataKey {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records METADATA_NOT_FOUND skip with context.key=%q but the chain-bound order targets key %q", seq, got, expected.metadataKey),
				seq, ledger, "", "",
			))

			return nil
		}

		if got := ctx["target"]; got != expected.metadataTarget {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records METADATA_NOT_FOUND skip with context.target=%q but the chain-bound order targets %q", seq, got, expected.metadataTarget),
				seq, ledger, "", "",
			))

			return nil
		}
		target := metadataTimelineTarget(expected.metadataTargetIsTx, expected.metadataTarget)
		uncertain, err := chainBound.metadataStateUncertain(ledger, target, expected.metadataKey, seq)
		if err != nil {
			return err
		}
		if uncertain {
			// Replay was already suppressed by an integrity finding; the
			// earlier execution may have been skipped without writing this key.
			return nil
		}

		// Consult the chain-bound metadata timeline. A SetMetadata /
		// SaveMetadata order records a presence witness directly from
		// formatTargetForSkipContext(order.Target). present==false is
		// authoritative absence: the audit chain covers the whole history.
		present, err := chainBound.metadataBefore(ledger, target, expected.metadataKey, seq)
		if err != nil {
			return err
		}

		if present {
			// Chain-bound state says the key was PRESENT just before
			// seq — a DeleteMetadata that ran on that state would have
			// succeeded, not skipped.
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records METADATA_NOT_FOUND skip on (target=%q, key=%q) but the audit chain shows the key was present at this sequence on ledger %q", seq, expected.metadataTarget, expected.metadataKey, ledger),
				seq, ledger, "", "",
			))

			return nil
		}

	case commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS,
		commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_NOT_FOUND:
		// Chain-bound Order was an AddAccountType (for ALREADY_EXISTS)
		// or RemoveAccountType (for NOT_FOUND) targeting `name`.
		// Two-layer verification:
		//
		//   1. context["name"] matches chain-bound value.
		//
		//   2. The chain-bound state at seq matches the reason:
		//      ALREADY_EXISTS ⇒ name was present just before seq,
		//      NOT_FOUND     ⇒ name was absent just before seq.
		//      Anything else would have produced a successful log
		//      (AddedAccountTypeLog / RemovedAccountTypeLog), not a
		//      skip. A tampered log that swaps success → skip fails
		//      this check because the timeline reflects the true
		//      chain-bound mutations.
		// Discriminate on the chain-bound action KIND, not on a non-empty
		// name: an AddAccountType/RemoveAccountType with a degenerate empty
		// name is still an AccountType order, so keying off accountTypeName
		// != "" would misclassify its legitimate skip as "not an AccountType
		// order" (finding checker.go:3472). Note processRemoveAccountType now
		// rejects an empty name as INVALID_PATTERN (non-skippable), so this
		// projection should not arise in practice — this is defense in depth.
		if !expected.isAccountTypeOrder {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records %s skip but the audited order on ledger %q is not an AccountType order", seq, reason, ledger),
				seq, ledger, "", "",
			))

			return nil
		}

		ctx := skipped.OrderSkipped.GetFacts()
		if got := ctx["name"]; got != expected.accountTypeName {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records %s skip with context.name=%q but the chain-bound order targets %q", seq, reason, got, expected.accountTypeName),
				seq, ledger, "", "",
			))

			return nil
		}

		present, err := chainBound.accountTypeBefore(ledger, expected.accountTypeName, seq)
		if err != nil {
			return err
		}

		mustBePresent := reason == commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS
		if present != mustBePresent {
			// The chain-bound timeline contradicts the skipped reason: the
			// audit chain covers the whole history, so the timeline is
			// authoritative in both directions.
			condition := "absent"
			if mustBePresent {
				condition = "present"
			}

			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records %s skip on account type %q but the audit chain shows the name was not %s at this sequence on ledger %q", seq, reason, expected.accountTypeName, condition, ledger),
				seq, ledger, "", "",
			))

			return nil
		}

	default:
		// Fail-loud fallback: the whitelist admitted this reason but no
		// verification branch replayed it against the audit chain. Any new
		// entry in admission's allowedSkippableReasons must land a matching
		// case above; until then, treat the projection as unverifiable.
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection with reason %s on ledger %q, but the checker has no reason-specific replay branch — the reason was added to the whitelist without extending verifySkippedOrder", seq, reason, ledger),
			seq, ledger, "", "",
		))
	}

	return nil
}

// dispatchElisionCheck runs the elision guard at every seq where the audit
// chain expected a skip, using expected.ledger (chain-bound) as the ledger
// context. A "valid skip projection" is a well-formed Apply payload with a
// non-nil Log/Data whose payload discriminant is LedgerLogPayload_OrderSkipped;
// anything else — a non-Apply payload (e.g. LogPayload_DeleteLedger), nil
// Apply.Log, nil Log.Data, or an Apply payload discriminant other than
// OrderSkipped — is treated as an elision candidate and forwarded to
// verifyExpectedSkipNotElided.
//
// Dispatching from the outer iteration (rather than from inside
// verifySkippedOrder) closes a bypass path: the Apply case's inline call
// only fires for well-formed Apply payloads with non-nil Log.Data, so a
// tampered projection stored as any other shape would previously escape
// the elision check entirely.
func dispatchElisionCheck(
	seq uint64,
	log *commonpb.Log,
	expectedSkippable map[uint64]*expectedSkippableOrder,
	chainBound *chainBoundState,
	callback func(*servicepb.CheckStoreEvent),
) error {
	expected, isExpected := expectedSkippable[seq]
	if !isExpected {
		return nil
	}

	if apl, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply); ok &&
		apl.Apply != nil &&
		apl.Apply.GetLog() != nil &&
		apl.Apply.GetLog().GetData() != nil {
		if _, isSkip := apl.Apply.GetLog().GetData().GetPayload().(*commonpb.LedgerLogPayload_OrderSkipped); isSkip {
			// Well-formed OrderSkipped projection: verifySkippedOrder
			// (called from the Apply branch of the iteration) already
			// validated the forward direction.
			return nil
		}
	}

	return verifyExpectedSkipNotElided(expected.ledger, seq, expectedSkippable, chainBound, callback)
}

// verifyExpectedSkipNotElided is the inverse-direction sibling of
// verifySkippedOrder: it fires when the audit chain says the FSM MUST have
// emitted an OrderSkipped log at this sequence (the originating order opted
// into skip AND the chain shows the skip condition was met) but the stored
// LedgerLog projection says otherwise (typically a forged CreatedTransaction).
//
// Without this check a tamperer could elide a skip and convince downstream
// readers a transaction landed when the FSM actually rolled it back: the
// LedgerLog is a projection of the audit chain, not hash-bound itself.
//
// Once we see a prior claim (`firstSeenSeq < seq`), the elision is
// positively proven by the hash-chained audit range.
func verifyExpectedSkipNotElided(
	ledger string,
	seq uint64,
	expectedSkippable map[uint64]*expectedSkippableOrder,
	chainBound *chainBoundState,
	callback func(*servicepb.CheckStoreEvent),
) error {
	expected, ok := expectedSkippable[seq]
	if !ok {
		// The originating order did not authorise any skippable reason; any
		// projection is fine (the FSM never had the option to skip).
		return nil
	}

	if expected.ledger != ledger {
		// Cross-ledger desync: the projection at this sequence is on a
		// different ledger than the chain-bound order targets. Either the
		// per-ledger LedgerLog routing is broken (a separate Check pass
		// catches that) or the projection was tampered to land elsewhere;
		// either way it is not the legitimate landing site of the audited
		// order, so leave the call to the other verifier.
		return nil
	}

	// Per-reason elision proof: we fire only when the chain-bound audit
	// state shows the skip condition WAS met at seq — otherwise the
	// projection could legitimately be a non-skip outcome. Reasons whose
	// audit-derived state cannot definitively prove "should have
	// skipped" (no correlator on expected, no state timeline) are left
	// to the forward direction, which catches forged OrderSkipped logs.
	switch {
	case slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT) && expected.reference != "":
		firstSeenSeq, claimed, err := chainBound.referenceClaim(ledger, expected.reference)
		if err != nil {
			return err
		}
		if !claimed || firstSeenSeq >= seq {
			return nil
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q is not an OrderSkipped projection but the chain-bound order opted into TRANSACTION_REFERENCE_CONFLICT skip and reference %q was already claimed at sequence %d", seq, ledger, expected.reference, firstSeenSeq),
			seq, ledger, "", "",
		))

	case slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED) && expected.transactionID != 0:
		firstRevertSeq, seen, err := chainBound.firstRevert(ledger, expected.transactionID)
		if err != nil {
			return err
		}
		if !seen || firstRevertSeq >= seq {
			return nil
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q is not an OrderSkipped projection but the chain-bound order opted into TRANSACTION_ALREADY_REVERTED skip and tx %d was already reverted at sequence %d", seq, ledger, expected.transactionID, firstRevertSeq),
			seq, ledger, "", "",
		))

	case slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND) && expected.metadataKey != "":
		target := metadataTimelineTarget(expected.metadataTargetIsTx, expected.metadataTarget)
		uncertain, err := chainBound.metadataStateUncertain(ledger, target, expected.metadataKey, seq)
		if err != nil {
			return err
		}
		if uncertain {
			return nil
		}
		present, err := chainBound.metadataBefore(ledger, target, expected.metadataKey, seq)
		if err != nil {
			return err
		}
		if present {
			// Chain shows PRESENT → a Delete would have succeeded, not
			// skipped. Any non-skip projection is a legitimate landing.
			return nil
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q is not an OrderSkipped projection but the chain-bound order opted into METADATA_NOT_FOUND skip and (target=%q, key=%q) was absent at this sequence", seq, ledger, expected.metadataTarget, expected.metadataKey),
			seq, ledger, "", "",
		))

	case (slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS) ||
		slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_NOT_FOUND)) && expected.isAccountTypeOrder:
		present, err := chainBound.accountTypeBefore(ledger, expected.accountTypeName, seq)
		if err != nil {
			return err
		}

		mustBePresent := slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS)
		if present != mustBePresent {
			// Chain-bound state contradicts the reason that would
			// have been skipped: no elision to prove.
			return nil
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q is not an OrderSkipped projection but the chain-bound order opted into %s skip and account type %q was in the expected state at this sequence", seq, ledger, elidedReasonForAccountType(mustBePresent), expected.accountTypeName),
			seq, ledger, "", "",
		))
	}

	return nil
}

// elidedReasonForAccountType returns the reason string that would have
// been surfaced by an OrderSkipped log on the elided account-type
// operation. Used only in the inverse-direction error message.
func elidedReasonForAccountType(present bool) string {
	if present {
		return "ACCOUNT_TYPE_ALREADY_EXISTS"
	}

	return "ACCOUNT_TYPE_NOT_FOUND"
}

type proposalBoundaryReader struct {
	auditCursor cursor.Cursor[*auditpb.AuditEntry]
	tracker     *domainreplay.ProposalBoundaryTracker
}

func (c *Checker) newProposalBoundaryReader(reader dal.PebbleReader) (*proposalBoundaryReader, error) {
	auditCursor, err := openPrimaryAuditEntries(reader)
	if err != nil {
		return nil, fmt.Errorf("reading audit entries: %w", err)
	}

	return &proposalBoundaryReader{
		auditCursor: auditCursor,
		tracker:     domainreplay.NewProposalBoundaryTracker(0),
	}, nil
}

func (r *proposalBoundaryReader) Next() (uint64, bool, error) {
	for {
		entry, err := r.auditCursor.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return 0, false, nil
			}

			return 0, false, fmt.Errorf("reading audit entry: %w", err)
		}

		success := entry.GetSuccess()
		if success == nil || success.GetMaxLogSequence() == 0 {
			continue
		}

		if boundary, ok := r.tracker.Accept(success.GetMaxLogSequence()); ok {
			return boundary, true, nil
		}
	}
}

func (r *proposalBoundaryReader) Close() error {
	if r == nil || r.auditCursor == nil {
		return nil
	}

	return r.auditCursor.Close()
}

// logSequenceFromAuditEntry extracts a representative log sequence from an
// audit entry for error reporting. Returns 0 for failure entries.
func logSequenceFromAuditEntry(entry *auditpb.AuditEntry) uint64 {
	if success := entry.GetSuccess(); success != nil {
		return success.GetMinLogSequence()
	}

	return 0
}

// compareSchema verifies each ledger's stored metadata schema
// (LedgerInfo.MetadataSchema) against the field-type declarations re-derived
// from the audit. The schema is a projection of CreateLedger.initial_schema +
// SetMetadataFieldType / RemovedMetadataFieldType orders; a stored schema that
// diverges from the replay is tampering or a restore-rebuild gap.
func (c *Checker) compareSchema(ctx context.Context, reader dal.PebbleReader, expected map[string]*commonpb.MetadataSchema, callback func(*servicepb.CheckStoreEvent)) error {
	ledgerCursor, err := query.ReadLedgers(ctx, reader)
	if err != nil {
		return fmt.Errorf("reading ledgers for schema verification: %w", err)
	}

	ledgers, err := cursor.Collect(ledgerCursor)
	if err != nil {
		return fmt.Errorf("collecting ledgers for schema verification: %w", err)
	}

	for _, info := range ledgers {
		// A soft-deleted ledger's schema is no longer part of the live
		// projection; its LedgerInfo is retained only as a tombstone.
		if info.GetDeletedAt() != nil {
			continue
		}

		name := info.GetName()
		if !schemaEqual(expected[name], info.GetMetadataSchema()) {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SCHEMA_MISMATCH,
				fmt.Sprintf("ledger %q metadata schema diverges from the audit-derived declarations", name),
				0, name, "", "",
			))
		}
	}

	return nil
}

// compareAccountTypes verifies each ledger's stored account types
// (LedgerInfo.AccountTypes) against the set re-derived from the audit
// (AddAccountType / RemoveAccountType). The logged AccountType is the exact
// object stored on LedgerInfo (processAddAccountType), so a proto.Equal
// divergence is tampering or a restore-rebuild gap.
func (c *Checker) compareAccountTypes(ctx context.Context, reader dal.PebbleReader, expected map[string]map[string]*commonpb.AccountType, callback func(*servicepb.CheckStoreEvent)) error {
	ledgerCursor, err := query.ReadLedgers(ctx, reader)
	if err != nil {
		return fmt.Errorf("reading ledgers for account-type verification: %w", err)
	}

	ledgers, err := cursor.Collect(ledgerCursor)
	if err != nil {
		return fmt.Errorf("collecting ledgers for account-type verification: %w", err)
	}

	for _, info := range ledgers {
		if info.GetDeletedAt() != nil {
			continue
		}

		name := info.GetName()
		if !accountTypesEqual(expected[name], info.GetAccountTypes()) {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_ACCOUNT_TYPE_MISMATCH,
				fmt.Sprintf("ledger %q account types diverge from the audit-derived declarations", name),
				0, name, "", "",
			))
		}
	}

	return nil
}

// compareLedgerPresence verifies that the live ledger set in the store matches
// the audit-derived one in both directions. compareSchema / compareAccountTypes
// iterate the ledgers Pebble returns and skip tombstones, so neither a LedgerInfo
// deleted outright / tampered to a tombstone (a ledger with only schema /
// account-type declarations and no volumes leaves nothing else to compare) nor an
// unaudited row injected into the store would surface — the projection passes see
// nothing on one side. knownLedgers is the audit-derived set (replay), never
// seeded from the live store, so both checks are honest. This is the
// store-side counterpart of the replay's UNKNOWN_LEDGER gate.
func (c *Checker) compareLedgerPresence(ctx context.Context, reader dal.PebbleReader, knownLedgers map[string]struct{}, callback func(*servicepb.CheckStoreEvent)) error {
	ledgerCursor, err := query.ReadLedgers(ctx, reader)
	if err != nil {
		return fmt.Errorf("reading ledgers for presence verification: %w", err)
	}

	ledgers, err := cursor.Collect(ledgerCursor)
	if err != nil {
		return fmt.Errorf("collecting ledgers for presence verification: %w", err)
	}

	// Only a live LedgerInfo counts. A ledger the audit still counts live but
	// whose stored entry is soft-deleted is tampering, and it cannot false-
	// positive: a legitimately deleted ledger is absent from knownLedgers
	// (DeleteLedger replay removes it).
	live := make(map[string]struct{}, len(ledgers))
	for _, info := range ledgers {
		if info.GetDeletedAt() != nil {
			continue
		}

		live[info.GetName()] = struct{}{}
	}

	// audit says live → the store must hold a live LedgerInfo.
	for name := range knownLedgers {
		if _, ok := live[name]; ok {
			continue
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MISSING_LEDGER,
			fmt.Sprintf("ledger %q is live in the audit but its stored LedgerInfo is missing or soft-deleted", name),
			0, name, "", "",
		))
	}

	// store holds a live LedgerInfo → the audit must have created it.
	for name := range live {
		if _, ok := knownLedgers[name]; ok {
			continue
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_UNAUDITED_LEDGER,
			fmt.Sprintf("ledger %q has a stored LedgerInfo with no CreateLedger in the audit", name),
			0, name, "", "",
		))
	}

	return nil
}

// accountTypesEqual compares two account-type sets by content, treating a nil
// map and an empty one as equal.
func accountTypesEqual(a, b map[string]*commonpb.AccountType) bool {
	if len(a) != len(b) {
		return false
	}

	for k, av := range a {
		bv, ok := b[k]
		if !ok || !proto.Equal(av, bv) {
			return false
		}
	}

	return true
}

// schemaEqual compares two metadata schemas by field-type content, treating a
// nil schema and one with no fields as equal (nil vs empty maps must not read
// as a divergence).
func schemaEqual(a, b *commonpb.MetadataSchema) bool {
	return fieldTypesEqual(a.GetAccountFields(), b.GetAccountFields()) &&
		fieldTypesEqual(a.GetTransactionFields(), b.GetTransactionFields()) &&
		fieldTypesEqual(a.GetLedgerFields(), b.GetLedgerFields())
}

func fieldTypesEqual(a, b map[string]*commonpb.MetadataFieldSchema) bool {
	if len(a) != len(b) {
		return false
	}

	for k, av := range a {
		bv, ok := b[k]
		if !ok || av.GetType() != bv.GetType() {
			return false
		}
	}

	return true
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
func (c *Checker) compareBoundaries(ctx context.Context, reader dal.PebbleReader, audited dal.OrderedReader, callback func(*servicepb.CheckStoreEvent)) error {
	return walkAuditProjection(ctx, reader, audited, c.attrs.Boundary,
		func(key []byte, stored, expected *raftcmdpb.LedgerBoundaries) error {
			name := string(key)
			emit := func(message string) {
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_BOUNDARY_MISMATCH,
					message, 0, name, "", ""))
			}
			switch {
			case stored == nil:
				emit(fmt.Sprintf("ledger %q has no stored boundaries (expected nextTransactionId=%d nextLogId=%d)",
					name, expected.GetNextTransactionId(), expected.GetNextLogId()))
			case expected == nil:
				emit(fmt.Sprintf("stored boundaries for ledger %q have no audit-derived expectation (ledger deleted or never created)", name))
			default:
				if stored.GetNextTransactionId() != expected.GetNextTransactionId() {
					emit(fmt.Sprintf("ledger %q boundary field nextTransactionId mismatch: stored %d, expected %d",
						name, stored.GetNextTransactionId(), expected.GetNextTransactionId()))
				}
				if stored.GetNextLogId() != expected.GetNextLogId() {
					emit(fmt.Sprintf("ledger %q boundary field nextLogId mismatch: stored %d, expected %d",
						name, stored.GetNextLogId(), expected.GetNextLogId()))
				}
			}

			return nil
		})
}

// compareReferences verifies the stored reference→txID uniqueness index
// (SubAttrReference) against the references re-derived from the replayed
// CreatedTransaction / RevertedTransaction logs. Expected rows for ledgers
// outside the audit-derived live set are skipped — the replay store keeps a
// deleted ledger's claims, but DeleteLedger removes the stored rows at apply.
// A STORED row for a non-live ledger is flagged for the same reason: nothing
// legitimately lingers past the same-apply purge.
func (c *Checker) compareReferences(ctx context.Context, reader dal.PebbleReader, replay *replayStore, callback func(*servicepb.CheckStoreEvent)) error {
	parseKey := func(canonicalKey []byte) (domain.TransactionReferenceKey, bool) {
		var rk domain.TransactionReferenceKey
		if err := rk.Unmarshal(canonicalKey); err != nil {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
				fmt.Sprintf("reference row has unparsable key %x: %v", canonicalKey, err), 0, "", "", ""))

			return rk, false
		}

		return rk, true
	}

	err := mergeProjection(ctx, reader, c.attrs.References, replay, replayPrefixReference, "reference", decodeReplayReference,
		func(rawKey []byte, actual, expected *commonpb.TransactionReferenceValue) error {
			rk, ok := parseKey(rawKey)
			if !ok {
				return nil
			}

			life, err := replay.ledgerLife(rk.LedgerName)
			if err != nil {
				return err
			}
			if life&ledgerLive == 0 {
				if actual != nil {
					callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
						fmt.Sprintf("stored reference %q for non-live ledger %q (transaction %d): DeleteLedger removes reference rows at apply, so this is an unaudited leftover",
							rk.Reference, rk.LedgerName, actual.GetTransactionId()), 0, rk.LedgerName, "", ""))
				}

				return nil
			}

			switch {
			case expected != nil && actual == nil:
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
					fmt.Sprintf("reference %q on ledger %q is missing from the store (audit assigned it to transaction %d)",
						rk.Reference, rk.LedgerName, expected.GetTransactionId()), 0, rk.LedgerName, "", ""))
			case expected == nil && actual != nil:
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
					fmt.Sprintf("stored reference %q on ledger %q (transaction %d) was never assigned by the audit",
						rk.Reference, rk.LedgerName, actual.GetTransactionId()), 0, rk.LedgerName, "", ""))
			case expected != nil && actual != nil && actual.GetTransactionId() != expected.GetTransactionId():
				callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REFERENCE_MISMATCH,
					fmt.Sprintf("reference %q on ledger %q points at transaction %d, audit assigned it to %d",
						rk.Reference, rk.LedgerName, actual.GetTransactionId(), expected.GetTransactionId()), 0, rk.LedgerName, "", ""))
			}

			return nil
		})
	if err != nil {
		return err
	}

	return ctx.Err()
}
