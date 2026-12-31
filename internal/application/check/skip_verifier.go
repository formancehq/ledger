package check

import (
	"fmt"
	"slices"
	"sort"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// skipVerifier owns one check's skip expectations and audit-derived timelines.
// Observation accepts only chain-verified items; reconciliation accepts the
// isolated audit replay. Stored projections are comparison inputs only.
// The chain-bound mirror position is also consumed by the mirror comparison.
type skipVerifier struct {
	expected   map[uint64]*expectedSkippableOrder
	chainBound *chainBoundState
}

func newSkipVerifier() *skipVerifier {
	return &skipVerifier{
		expected:   make(map[uint64]*expectedSkippableOrder),
		chainBound: newChainBoundState(),
	}
}

func (v *skipVerifier) observeAuditItems(items []*auditpb.AuditItem, minLogSeq, maxLogSeq uint64) ([]*raftcmdpb.Order, error) {
	return collectExpectedSkippable(items, minLogSeq, maxLogSeq, v.expected, v.chainBound)
}

func (v *skipVerifier) reconcileReplay(items []*auditpb.AuditItem, orders []*raftcmdpb.Order, logs []*commonpb.Log) {
	reconcileReplayedChainBound(items, orders, logs, v.chainBound)
}

func (v *skipVerifier) markUnreplayedMetadata(items []*auditpb.AuditItem, orders []*raftcmdpb.Order) {
	markUnreplayedExecutionMetadata(items, orders, v.chainBound)
}

func (v *skipVerifier) verifySavedMetadata(ledger string, seq uint64, payload *commonpb.LedgerLogPayload, callback func(*servicepb.CheckStoreEvent)) {
	verifySavedMetadataAgainstAuditedOrder(ledger, seq, payload, v.chainBound, callback)
}

func (v *skipVerifier) verifySkippedOrder(ledger string, seq uint64, payload *commonpb.LedgerLogPayload, callback func(*servicepb.CheckStoreEvent)) {
	verifySkippedOrder(ledger, seq, payload, v.expected, v.chainBound, callback)
}

func (v *skipVerifier) verifyElision(seq uint64, log *commonpb.Log, callback func(*servicepb.CheckStoreEvent)) {
	dispatchElisionCheck(seq, log, v.expected, v.chainBound, callback)
}

// auditedMirrorV2LogIDs borrows the audit-derived maxima for the separate mirror
// projection comparison. The caller must not mutate this expected-state map.
func (v *skipVerifier) auditedMirrorV2LogIDs() map[string]uint64 {
	return v.chainBound.maxMirrorV2LogID
}

// reconcileReplayedChainBound corrects order-derived checker projections using
// the replayed log for each order. Skipped creates, skipped executions, and
// metadata-only scripts consume no transaction ID; skipped orders also write
// no account metadata.
// Created and reverted transactions provide their actual IDs and metadata,
// while a created transaction confirms an ExecuteNumscript reference claim.
// Metadata-only scripts contribute their emitted account metadata instead of
// a speculative transaction slot.
func reconcileReplayedChainBound(items []*auditpb.AuditItem, orders []*raftcmdpb.Order, logs []*commonpb.Log, chainBound *chainBoundState) {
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
		log := bySequence[items[i].GetLogSequence()]
		if log == nil {
			continue
		}

		ledger := order.GetLedgerScoped().GetLedger()
		if create := order.GetLedgerScoped().GetApply().GetCreateTransaction(); create != nil &&
			log.GetPayload().GetApply().GetLog().GetData().GetOrderSkipped() != nil {
			if _, speculative := chainBound.speculativeCreateTxIDs[items[i].GetLogSequence()]; speculative {
				if next := chainBound.nextTxID[ledger]; next > 1 {
					chainBound.nextTxID[ledger] = next - 1
				}
				for account, metadata := range create.GetAccountMetadata() {
					for key := range metadata.GetValues() {
						target := metadataTimelineTarget(false, account)
						mutations := chainBound.metadata[ledger][target][key]
						chainBound.metadata[ledger][target][key] = slices.DeleteFunc(mutations, func(m chainBoundMutation) bool {
							return m.seq == items[i].GetLogSequence()
						})
					}
				}
			}

			continue
		}
		if execution := order.GetLedgerScoped().GetApply().GetExecuteNumscript(); execution != nil &&
			log.GetPayload().GetApply().GetLog().GetData().GetOrderSkipped() != nil {
			// The order scan could not know the script's outcome. A skipped
			// execution neither consumes a transaction ID nor writes metadata.
			if next := chainBound.nextTxID[ledger]; next > 1 {
				chainBound.nextTxID[ledger] = next - 1
			}
			for account, metadata := range execution.GetAccountMetadata() {
				for key := range metadata.GetValues() {
					target := metadataTimelineTarget(false, account)
					mutations := chainBound.metadata[ledger][target][key]
					chainBound.metadata[ledger][target][key] = slices.DeleteFunc(mutations, func(m chainBoundMutation) bool {
						return m.seq == items[i].GetLogSequence()
					})
				}
			}

			continue
		}

		// Seed transaction-scoped predicates from the replayed transaction, not
		// from the order-derived counter: a metadata-only order earlier in the
		// same entry consumes no FSM transaction id, so the speculative
		// allocation is one too high for every later create.
		if tx := log.GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction(); tx != nil {
			if execution := order.GetLedgerScoped().GetApply().GetExecuteNumscript(); execution != nil && execution.GetReference() != "" {
				rememberReferenceClaim(chainBound.references, ledger, execution.GetReference(), items[i].GetLogSequence())
			}
			if _, anchored := chainBound.ledgerCreationSeen[ledger]; anchored {
				rememberReferenceTxID(chainBound.referenceTxIDs, ledger, tx.GetReference(), tx.GetId())

				target := metadataTimelineTarget(true, strconv.FormatUint(tx.GetId(), 10))
				for key := range tx.GetMetadata() {
					appendMetadataMutation(chainBound.metadata, ledger, target, key, items[i].GetLogSequence(), true)
				}
			}

			continue
		}

		if tx := log.GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction().GetRevertTransaction(); tx != nil {
			if _, anchored := chainBound.ledgerCreationSeen[ledger]; anchored {
				target := metadataTimelineTarget(true, strconv.FormatUint(tx.GetId(), 10))
				for key := range tx.GetMetadata() {
					appendMetadataMutation(chainBound.metadata, ledger, target, key, items[i].GetLogSequence(), true)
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
		for account, metadata := range payload.GetAccountMetadata() {
			for key := range metadata.GetValues() {
				appendMetadataMutation(chainBound.metadata, ledger, metadataTimelineTarget(false, account), key, items[i].GetLogSequence(), true)
			}
		}
	}
}

// markUnreplayedExecutionMetadata records where the order scan cannot tell
// whether an execution wrote caller account metadata or was skipped.
func markUnreplayedExecutionMetadata(items []*auditpb.AuditItem, orders []*raftcmdpb.Order, chainBound *chainBoundState) {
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
				if first := chainBound.unreplayedExecutionMetadata[identity]; first == 0 || seq < first {
					chainBound.unreplayedExecutionMetadata[identity] = seq
				}
			}
		}
	}
}

// metadataStateUncertain reports that a prior execution may have been skipped.
// Once replay is incomplete, later order-derived mutations cannot restore a
// definitive presence witness for this key in the current check.
func metadataStateUncertain(chainBound *chainBoundState, ledger, target, key string, seq uint64) bool {
	uncertainSeq := chainBound.unreplayedExecutionMetadata[metadataTimelineKey{ledger: ledger, target: target, key: key}]

	return uncertainSeq != 0 && uncertainSeq < seq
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
	// savedMetadata is the exact SavedMetadata payload expected at each log
	// sequence, reconstructed from the hash-bound serialized order. The log
	// projection must be checked against this value before replay can use it as
	// the expected-state oracle for metadata projections.
	savedMetadata map[uint64]chainBoundSavedMetadata
	references    map[string]map[string]uint64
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
	maxMirrorV2LogID map[string]uint64
}

type chainBoundSavedMetadata struct {
	ledger  string
	payload *commonpb.SavedMetadata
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
		savedMetadata:               make(map[uint64]chainBoundSavedMetadata),
		references:                  make(map[string]map[string]uint64),
		referenceTxIDs:              make(map[string]map[string]uint64),
		reverted:                    make(map[string]map[uint64]uint64),
		metadata:                    make(map[string]map[string]map[string][]chainBoundMutation),
		unreplayedExecutionMetadata: make(map[metadataTimelineKey]uint64),
		accountTypes:                make(map[string]map[string][]chainBoundMutation),
		speculativeCreateTxIDs:      make(map[uint64]struct{}),
		nextTxID:                    make(map[string]uint64),
		ledgerCreationSeen:          make(map[string]struct{}),
		maxMirrorV2LogID:            make(map[string]uint64),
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
	chainBound *chainBoundState,
	callback func(*servicepb.CheckStoreEvent),
) {
	expected, ok := chainBound.savedMetadata[seq]
	if !ok {
		return
	}

	// An authorised OrderSkipped is validated by verifySkippedOrder. It is the
	// only legitimate alternative to the SavedMetadata payload for an audited
	// metadata order that opted into a skippable failure.
	if payload.GetOrderSkipped() != nil {
		return
	}

	actual := payload.GetSavedMetadata()
	if ledger == expected.ledger && actual != nil && proto.Equal(actual, expected.payload) {
		return
	}

	callback(errorEvent(
		servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
		fmt.Sprintf("log %d SavedMetadata payload on ledger %q does not match the chain-bound metadata order for ledger %q", seq, ledger, expected.ledger),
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

	// The range verifier reports duplicate item positions. Fold at most one
	// item per position so a corrupt row cannot advance this counter twice.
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
		// function's own concerns (failure-side items, invalid out-of-range
		// references, duplicate sequences), and a caller applying different
		// filters still needs the order.
		decoded[i] = order

		logSeq := item.GetLogSequence()
		if logSeq == 0 {
			// Failure-side audit items get LogSequence=0 (no log was
			// produced); they do not feed either output map.
			continue
		}

		// The range verifier reports positions outside the fresh-log window.
		if logSeq < minLogSeq || logSeq > maxLogSeq {
			continue
		}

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

		if am := apply.GetAddMetadata(); am != nil {
			chainBound.savedMetadata[logSeq] = chainBoundSavedMetadata{
				ledger: ledger,
				payload: &commonpb.SavedMetadata{
					Target:   am.GetTarget(),
					Metadata: am.GetMetadata(),
				},
			}
		} else if mi := ls.GetMirrorIngest(); mi != nil {
			if sm := mi.GetEntry().GetSavedMetadata(); sm != nil {
				chainBound.savedMetadata[logSeq] = chainBoundSavedMetadata{
					ledger: ledger,
					payload: &commonpb.SavedMetadata{
						Target:   sm.GetTarget(),
						Metadata: sm.GetMetadata(),
					},
				}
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
		if ref := ct.GetReference(); ref != "" {
			rememberReferenceClaim(chainBound.references, ledger, ref, logSeq)
		}

		if mi := ls.GetMirrorIngest(); mi != nil {
			recordMirrorIngestMutations(mi.GetEntry(), ledger, logSeq, chainBound)
		}

		// Audit-derived state timelines for the non-CreateTransaction
		// reasons. Recorded from serialized_order regardless of whether
		// the emitting order opted into skip — a later skip on the same
		// key/id needs the full prior history to answer "was the
		// underlying condition true?".
		if err := recordChainBoundMutations(ls, ledger, logSeq, chainBound); err != nil {
			return decoded, err
		}

		reasons := apply.GetSkippableReasons()
		if len(reasons) == 0 {
			continue
		}

		exp := &expectedSkippableOrder{
			reasons: reasons,
			ledger:  ledger,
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

		expectedSkippable[logSeq] = exp
	}

	return decoded, nil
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
		if _, seen := chainBound.nextTxID[ledger]; !seen {
			chainBound.nextTxID[ledger] = 1
		}

		chainBound.ledgerCreationSeen[ledger] = struct{}{}

		for name := range cl.GetAccountTypes() {
			if name != "" {
				appendAccountTypeMutation(chainBound.accountTypes, ledger, name, logSeq, true)
			}
		}
	}

	apply := ls.GetApply()
	if apply == nil {
		return nil
	}

	if am := apply.GetAddMetadata(); am != nil {
		target := metadataTimelineTargetFromProto(am.GetTarget())
		if target != "" {
			for key := range am.GetMetadata() {
				appendMetadataMutation(chainBound.metadata, ledger, target, key, logSeq, true)
			}
		}
	}

	if dm := apply.GetDeleteMetadata(); dm != nil {
		target := metadataTimelineTargetFromProto(dm.GetTarget())
		key := dm.GetKey()
		if target != "" && key != "" {
			appendMetadataMutation(chainBound.metadata, ledger, target, key, logSeq, false)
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
		createApplied := !conflictSkippable ||
			(!chainBoundCreateTxSkipped(ledger, ct, logSeq, chainBound) &&
				!chainBoundCreateTxApplicationUncertain(ledger, ct, logSeq, chainBound))
		if createApplied {
			// account_metadata targets are known independently of the
			// FSM-allocated tx id, so they don't need the anchored-ledger
			// gate the tx-scoped block below applies — but they DO require
			// the order to have PROVABLY applied (finding checker.go:2205 —
			// seeding an unconfirmed create's account_metadata as present
			// would false-positive a later legitimate METADATA_NOT_FOUND
			// skip on that key).
			for account, mm := range ct.GetAccountMetadata() {
				if account == "" {
					continue
				}

				for key := range mm.GetValues() {
					appendMetadataMutation(chainBound.metadata, ledger, metadataTimelineTarget(false, account), key, logSeq, true)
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
		for account, mm := range execution.GetAccountMetadata() {
			for key := range mm.GetValues() {
				appendMetadataMutation(chainBound.metadata, ledger, metadataTimelineTarget(false, account), key, logSeq, true)
			}
		}
		// The order does not reveal whether the script emitted postings. The
		// replayed log reconciles the speculative slot for metadata-only output.
		if _, err := allocateChainBoundTxID(ledger, chainBound); err != nil {
			return err
		}
	}

	if rt := apply.GetRevertTransaction(); rt != nil {
		if !chainBoundRevertSkipped(ledger, rt, chainBound) {
			// The revert creates a NEW tx (with the inverse
			// postings); RevertTransactionOrder.metadata targets that
			// new tx. Chain-bound.reverted is bumped WITH the
			// ORIGINAL tx id (first-revert-wins), separately from
			// counter allocation.
			rememberFirstRevert(chainBound.reverted, ledger, rt.GetTransactionId(), logSeq)

			_, err := allocateChainBoundTxID(ledger, chainBound)
			if err != nil {
				return err
			}
		}
	}

	if aa := apply.GetAddAccountType(); aa != nil {
		if name := aa.GetAccountType().GetName(); name != "" {
			appendAccountTypeMutation(chainBound.accountTypes, ledger, name, logSeq, true)
		}
	}

	if ra := apply.GetRemoveAccountType(); ra != nil {
		if name := ra.GetName(); name != "" {
			appendAccountTypeMutation(chainBound.accountTypes, ledger, name, logSeq, false)
		}
	}

	return nil
}

// allocateChainBoundTxID mirrors the FSM's boundary bump: returns the
// current nextTxID for the ledger, then increments. Auto-initialises to
// 1 (matching CreateLedger's initial value) when the ledger's counter
// has not been seeded yet.
func allocateChainBoundTxID(ledger string, chainBound *chainBoundState) (uint64, *domain.ErrSequenceExhausted) {
	current, seen := chainBound.nextTxID[ledger]
	if !seen {
		current = 1
	}

	next, err := domain.CheckedNextSequence(current, domain.SequenceCounterTransactionID)
	if err != nil {
		return 0, err
	}
	chainBound.nextTxID[ledger] = next

	return current, nil
}

// chainBoundCreateTxSkipped predicts whether a CreateTransactionOrder
// would have been converted to an OrderSkippedLog by the FSM. Today
// only TRANSACTION_REFERENCE_CONFLICT is skippable on that action, and
// the sub-processor detects the conflict via a chain-bound reference
// claim strictly earlier than the current logSeq. Consulting
// chainBound.references BEFORE the current item's reference is recorded
// answers "was this reference already claimed by an earlier live entry?".
func chainBoundCreateTxSkipped(
	ledger string,
	ct *raftcmdpb.CreateTransactionOrder,
	logSeq uint64,
	chainBound *chainBoundState,
) bool {
	if ct == nil {
		return false
	}

	ref := ct.GetReference()
	if ref == "" {
		return false
	}

	firstSeenSeq, claimed := chainBound.references[ledger][ref]
	if !claimed {
		return false
	}

	return firstSeenSeq < logSeq
}

// chainBoundCreateTxApplicationUncertain reports whether we CANNOT prove a
// CreateTransactionOrder actually applied (vs. having been skipped by an
// earlier TRANSACTION_REFERENCE_CONFLICT). It isolates the indeterminate
// case so callers do not assert the create's metadata as present when its
// application is unproven.
//
// The case is indeterminate exactly when the order declares a reference, NO
// claim is visible STRICTLY BEFORE this order's own log sequence (the
// collectExpectedSkippable caller records the create's own claim at logSeq
// before this runs, so we compare against logSeq exactly as
// chainBoundCreateTxSkipped does), AND the ledger is unanchored — its
// CreateLedger was never witnessed on the chain, which on a well-formed
// store cannot happen (finding checker.go:2205).
func chainBoundCreateTxApplicationUncertain(
	ledger string,
	ct *raftcmdpb.CreateTransactionOrder,
	logSeq uint64,
	chainBound *chainBoundState,
) bool {
	if ct == nil {
		return false
	}

	ref := ct.GetReference()
	if ref == "" {
		// No reference → no TRANSACTION_REFERENCE_CONFLICT possible → the
		// create always applied.
		return false
	}

	if firstSeenSeq, claimed := chainBound.references[ledger][ref]; claimed && firstSeenSeq < logSeq {
		// A strictly-earlier claim is visible:
		// chainBoundCreateTxSkipped already decided skip vs. apply
		// authoritatively. (A claim at >= logSeq is this create's own,
		// recorded by the caller before this check.)
		return false
	}

	// No earlier visible claim. Authoritative "never claimed before →
	// applied" only when the ledger is anchored (full history available).
	_, anchored := chainBound.ledgerCreationSeen[ledger]

	return !anchored
}

// chainBoundRevertSkipped predicts whether a RevertTransactionOrder
// would have been converted to an OrderSkippedLog by the FSM. Only
// TRANSACTION_ALREADY_REVERTED is skippable on revert, and the
// sub-processor gates on chain-bound.reverted[ledger][txID] existing
// strictly earlier than this order. Consulting the map BEFORE the
// current revert is recorded answers "was tx already reverted?".
func chainBoundRevertSkipped(
	ledger string,
	rt *raftcmdpb.RevertTransactionOrder,
	chainBound *chainBoundState,
) bool {
	if rt == nil {
		return false
	}

	txID := rt.GetTransactionId()
	if txID == 0 {
		return false
	}

	_, seen := chainBound.reverted[ledger][txID]

	return seen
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
) {
	if entry == nil {
		return
	}

	// Track the highest audited source v2_log_id per ledger (any ingest kind
	// carries it on the wrapping MirrorLogEntry). compareMirrorV2LogID bounds
	// the stored LedgerBoundaries.last_mirror_v2_log_id against this max.
	if v2 := entry.GetV2LogId(); v2 > chainBound.maxMirrorV2LogID[ledger] {
		chainBound.maxMirrorV2LogID[ledger] = v2
	}

	if mct := entry.GetCreatedTransaction(); mct != nil {
		if ref := mct.GetReference(); ref != "" {
			rememberReferenceClaim(chainBound.references, ledger, ref, logSeq)
			// Mirror ingestion preserves the source ledger's tx id, so the
			// owning tx id for a mirror-claimed reference is carried on the
			// entry — record it for existingTransactionId verification.
			rememberReferenceTxID(chainBound.referenceTxIDs, ledger, ref, mct.GetTransactionId())
		}

		// account_metadata: applied by processMirrorCreatedTransaction via
		// AccountMetadata().Put — seed each (account, key) as present so a
		// later forged METADATA_NOT_FOUND skip on a mirror-applied key is
		// caught by the live presence witness (invariant #8).
		for account, mm := range mct.GetAccountMetadata() {
			if account == "" {
				continue
			}

			for key := range mm.GetValues() {
				appendMetadataMutation(chainBound.metadata, ledger, metadataTimelineTarget(false, account), key, logSeq, true)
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

				appendMetadataMutation(chainBound.metadata, ledger, target, key, logSeq, true)
			}
		}
	}

	if mrt := entry.GetRevertedTransaction(); mrt != nil {
		rememberFirstRevert(chainBound.reverted, ledger, mrt.GetRevertedTransactionId(), logSeq)
	}

	if msm := entry.GetSavedMetadata(); msm != nil {
		target := metadataTimelineTargetFromProto(msm.GetTarget())
		if target != "" {
			for key := range msm.GetMetadata() {
				appendMetadataMutation(chainBound.metadata, ledger, target, key, logSeq, true)
			}
		}
	}

	if mdm := entry.GetDeletedMetadata(); mdm != nil {
		target := metadataTimelineTargetFromProto(mdm.GetTarget())
		key := mdm.GetKey()
		if target != "" && key != "" {
			appendMetadataMutation(chainBound.metadata, ledger, target, key, logSeq, false)
		}
	}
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
) {
	skipped, ok := payload.GetPayload().(*commonpb.LedgerLogPayload_OrderSkipped)
	if !ok {
		// The projection at `seq` is NOT an OrderSkippedLog. The elision
		// check (inverse direction) is dispatched at the outer log
		// iteration scope by dispatchElisionCheck so it also fires for
		// tampered projections that never reach this well-formed Apply-log
		// path (non-Apply payload, nil Apply.Log, nil Data). Return
		// silently here — the outer dispatch owns the alert.
		return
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

		return
	}

	reason := skipped.OrderSkipped.GetReason()
	_, detailsErr := domain.FailureFactsFromDetails(skipped.OrderSkipped.GetDetails())
	if detailsErr != nil {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records invalid structured skip failure on ledger %q: %v", seq, ledger, detailsErr),
			seq, ledger, "", "",
		))

		return
	}

	if reason == commonpb.ErrorReason_ERROR_REASON_UNSPECIFIED {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection with UNSPECIFIED reason in ledger %q", seq, ledger),
			seq, ledger, "", "",
		))

		return
	}

	if domain.KindForReason(reason) == domain.KindInternal {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection with KindInternal reason %s in ledger %q (structural failures must never skip)", seq, reason, ledger),
			seq, ledger, "", "",
		))

		return
	}

	expected, ok := expectedSkippable[seq]
	if !ok {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection (reason %s) but the originating order did not authorise any skippable reason", seq, reason),
			seq, ledger, "", "",
		))

		return
	}

	if !slices.Contains(expected.reasons, reason) {
		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d records an OrderSkipped projection with reason %s that is not in the originating order's skippable_reasons whitelist", seq, reason),
			seq, ledger, "", "",
		))

		return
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

		return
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

			return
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

			return
		}

		if got := ctx["ledger"]; got != expected.ledger {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_REFERENCE_CONFLICT skip with context.ledger=%q but the chain-bound order targets ledger %q", seq, got, expected.ledger),
				seq, ledger, "", "",
			))

			return
		}

		// Pin context["existingTransactionId"] against the owning tx id the
		// checker recorded for the first successful claim of this reference
		// (chainBound.referenceTxIDs, populated from replayed CreatedTransaction
		// data or mirror ingestion). A tamperer who rewrites this field to
		// misattribute the conflicting transaction is caught here. Stays
		// permissive only when the owning id is not derivable (ownerTxID==0).
		if ownerTxID := chainBound.referenceTxIDs[ledger][expected.reference]; ownerTxID != 0 {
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

				return
			}
		}

		// Look up the reference in the audit-derived map. firstSeenSeq is
		// strictly less than seq because chainBound.references only retains
		// the first claim for each reference (re-claims on the same ref
		// later — including the very order producing this skip log — do
		// not move it).
		firstSeenSeq, claimed := chainBound.references[ledger][expected.reference]
		if !claimed || firstSeenSeq >= seq {
			// No earlier claim in the audit range: the audit chain covers the
			// whole history, so a missing claim proves fabrication.

			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_REFERENCE_CONFLICT skip but reference %q was not claimed on ledger %q before this sequence", seq, expected.reference, ledger),
				seq, ledger, "", "",
			))

			return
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

			return
		}

		ctx := skipped.OrderSkipped.GetFacts()
		want := strconv.FormatUint(expected.transactionID, 10)
		if got := ctx["transactionId"]; got != want {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_ALREADY_REVERTED skip with context.transactionId=%q but the chain-bound order targets %s", seq, got, want),
				seq, ledger, "", "",
			))

			return
		}

		firstRevertSeq, seen := chainBound.reverted[ledger][expected.transactionID]
		if !seen || firstRevertSeq >= seq {
			// No earlier successful revert in the audit range: the chain
			// covers the whole history, so the skip is fabricated.

			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records TRANSACTION_ALREADY_REVERTED skip but tx %d was not reverted on ledger %q before this sequence", seq, expected.transactionID, ledger),
				seq, ledger, "", "",
			))

			return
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

			return
		}

		ctx := skipped.OrderSkipped.GetFacts()
		if got := ctx["key"]; got != expected.metadataKey {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records METADATA_NOT_FOUND skip with context.key=%q but the chain-bound order targets key %q", seq, got, expected.metadataKey),
				seq, ledger, "", "",
			))

			return
		}

		if got := ctx["target"]; got != expected.metadataTarget {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records METADATA_NOT_FOUND skip with context.target=%q but the chain-bound order targets %q", seq, got, expected.metadataTarget),
				seq, ledger, "", "",
			))

			return
		}
		if metadataStateUncertain(chainBound, ledger, metadataTimelineTarget(expected.metadataTargetIsTx, expected.metadataTarget), expected.metadataKey, seq) {
			// Replay was already suppressed by an integrity finding; the
			// earlier execution may have been skipped without writing this key.
			return
		}

		// Consult the chain-bound metadata timeline. A SetMetadata /
		// SaveMetadata order records a presence witness directly from
		// formatTargetForSkipContext(order.Target). present==false is
		// authoritative absence: the audit chain covers the whole history.
		present, _ := mutationStateWithWitness(chainBound.metadata[ledger][metadataTimelineTarget(expected.metadataTargetIsTx, expected.metadataTarget)][expected.metadataKey], seq)

		if present {
			// Chain-bound state says the key was PRESENT just before
			// seq — a DeleteMetadata that ran on that state would have
			// succeeded, not skipped.
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records METADATA_NOT_FOUND skip on (target=%q, key=%q) but the audit chain shows the key was present at this sequence on ledger %q", seq, expected.metadataTarget, expected.metadataKey, ledger),
				seq, ledger, "", "",
			))

			return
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

			return
		}

		ctx := skipped.OrderSkipped.GetFacts()
		if got := ctx["name"]; got != expected.accountTypeName {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
				fmt.Sprintf("log %d records %s skip with context.name=%q but the chain-bound order targets %q", seq, reason, got, expected.accountTypeName),
				seq, ledger, "", "",
			))

			return
		}

		present, _ := mutationStateWithWitness(chainBound.accountTypes[ledger][expected.accountTypeName], seq)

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

			return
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
) {
	expected, isExpected := expectedSkippable[seq]
	if !isExpected {
		return
	}

	if apl, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply); ok &&
		apl.Apply != nil &&
		apl.Apply.GetLog() != nil &&
		apl.Apply.GetLog().GetData() != nil {
		if _, isSkip := apl.Apply.GetLog().GetData().GetPayload().(*commonpb.LedgerLogPayload_OrderSkipped); isSkip {
			// Well-formed OrderSkipped projection: verifySkippedOrder
			// (called from the Apply branch of the iteration) already
			// validated the forward direction.
			return
		}
	}

	verifyExpectedSkipNotElided(expected.ledger, seq, expectedSkippable, chainBound, callback)
}

// verifyExpectedSkipNotElided is the inverse-direction sibling of
// verifySkippedOrder: it fires when the audit chain says the FSM MUST have
// emitted an OrderSkipped log at this sequence (the originating order opted
// into skip AND the chain shows the skip condition was met) but the stored
// LedgerLog projection says otherwise (typically a forged CreatedTransaction).
//
// The effects digest authenticates the committed log. This replay check
// verifies that the committed result agrees with the accepted order.
//
// Once we see a prior claim (`firstSeenSeq < seq`), the elision is
// positively proven by the hash-chained audit range.
func verifyExpectedSkipNotElided(
	ledger string,
	seq uint64,
	expectedSkippable map[uint64]*expectedSkippableOrder,
	chainBound *chainBoundState,
	callback func(*servicepb.CheckStoreEvent),
) {
	expected, ok := expectedSkippable[seq]
	if !ok {
		// The originating order did not authorise any skippable reason; any
		// projection is fine (the FSM never had the option to skip).
		return
	}

	if expected.ledger != ledger {
		// Cross-ledger desync: the projection at this sequence is on a
		// different ledger than the chain-bound order targets. Either the
		// per-ledger LedgerLog routing is broken (a separate Check pass
		// catches that) or the projection was tampered to land elsewhere;
		// either way it is not the legitimate landing site of the audited
		// order, so leave the call to the other verifier.
		return
	}

	// Per-reason elision proof: we fire only when the chain-bound audit
	// state shows the skip condition WAS met at seq — otherwise the
	// projection could legitimately be a non-skip outcome. Reasons whose
	// audit-derived state cannot definitively prove "should have
	// skipped" (no correlator on expected, no state timeline) are left
	// to the forward direction, which catches forged OrderSkipped logs.
	switch {
	case slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT) && expected.reference != "":
		firstSeenSeq, claimed := chainBound.references[ledger][expected.reference]
		if !claimed || firstSeenSeq >= seq {
			return
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q is not an OrderSkipped projection but the chain-bound order opted into TRANSACTION_REFERENCE_CONFLICT skip and reference %q was already claimed at sequence %d", seq, ledger, expected.reference, firstSeenSeq),
			seq, ledger, "", "",
		))

	case slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED) && expected.transactionID != 0:
		firstRevertSeq, seen := chainBound.reverted[ledger][expected.transactionID]
		if !seen || firstRevertSeq >= seq {
			return
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q is not an OrderSkipped projection but the chain-bound order opted into TRANSACTION_ALREADY_REVERTED skip and tx %d was already reverted at sequence %d", seq, ledger, expected.transactionID, firstRevertSeq),
			seq, ledger, "", "",
		))

	case slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND) && expected.metadataKey != "":
		if metadataStateUncertain(chainBound, ledger, metadataTimelineTarget(expected.metadataTargetIsTx, expected.metadataTarget), expected.metadataKey, seq) {
			return
		}
		present, _ := mutationStateWithWitness(chainBound.metadata[ledger][metadataTimelineTarget(expected.metadataTargetIsTx, expected.metadataTarget)][expected.metadataKey], seq)
		if present {
			// Chain shows PRESENT → a Delete would have succeeded, not
			// skipped. Any non-skip projection is a legitimate landing.
			return
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q is not an OrderSkipped projection but the chain-bound order opted into METADATA_NOT_FOUND skip and (target=%q, key=%q) was absent at this sequence", seq, ledger, expected.metadataTarget, expected.metadataKey),
			seq, ledger, "", "",
		))

	case (slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS) ||
		slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_NOT_FOUND)) && expected.isAccountTypeOrder:
		present, _ := mutationStateWithWitness(chainBound.accountTypes[ledger][expected.accountTypeName], seq)

		mustBePresent := slices.Contains(expected.reasons, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS)
		if present != mustBePresent {
			// Chain-bound state contradicts the reason that would
			// have been skipped: no elision to prove.
			return
		}

		callback(errorEvent(
			servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_INVALID_SKIP,
			fmt.Sprintf("log %d on ledger %q is not an OrderSkipped projection but the chain-bound order opted into %s skip and account type %q was in the expected state at this sequence", seq, ledger, elidedReasonForAccountType(mustBePresent), expected.accountTypeName),
			seq, ledger, "", "",
		))
	}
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
