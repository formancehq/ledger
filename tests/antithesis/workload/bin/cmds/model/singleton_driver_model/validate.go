package main

import (
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/holiman/uint256"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
)

// The model-conformance checks: every observed server outcome — a committed
// bulk, a failed bulk, or a read — is checked against the model (model.go) over
// the candidate states candidateBases enumerates (search.go). Each check asserts
// at its own callsite with a literal message; Antithesis catalogues assertions by
// callsite and literal, so these must not be factored behind a shared assert.

// validateBulkSuccess records a committed bulk and cross-checks it against the
// forward model. Caller holds c.mu.
func (c *Checker) validateBulkSuccess(bulk oracle.Bulk, resp *servicepb.ApplyResponse) {
	dbgf("BULK OK: ledgers=%s reqKinds=%s logSeqs=%s typeOps=%s meta=%s", bulkLedgers(bulk), requestKinds(bulk), logSeqs(resp.GetLogs()), typeOps(bulk), bulkMeta(bulk))

	c.crossCheckCommit(bulk, resp)
	c.recordIndexCreates(bulk, resp)
	for i, req := range bulk.Requests {
		switch {
		case req.GetCreateLedger() != nil:
			name := req.GetCreateLedger().GetName()
			c.ledgerMu.Lock()
			if !slices.Contains(c.ledgerNames, name) {
				c.ledgerNames = append(c.ledgerNames, name)
			}
			c.ledgerMu.Unlock()
		case req.GetDeleteLedger() != nil:
			name := req.GetDeleteLedger().GetName()
			delete(c.indexCreateSeq, name)
			delete(c.indexPromotions, name)
			for key, obs := range c.retypeObs {
				if obs.ledger == name {
					delete(c.retypeObs, key)
				}
			}
			c.pendingDeleted[name] = struct{}{}
		case req.GetPromoteLedger() != nil:
			c.pendingPromoted[req.GetPromoteLedger().GetLedger()] = struct{}{}
		case req.GetApply() != nil && i < len(resp.GetLogs()) && isSuccessfulBusinessWrite(req, resp.GetLogs()[i]):
			ledger := req.GetApply().GetLedger()
			if _, pending := c.pendingPromoted[ledger]; pending {
				emitCoverage(true, coveragePromotionMessage, internal.Details{"ledger": ledger})
				delete(c.pendingPromoted, ledger)
			}
		}
	}
}

// isSuccessfulBusinessWrite reports whether a committed Apply proved that a
// promoted ledger accepts ordinary business traffic. Mirror-safe configuration
// actions and skipped orders do not establish that property.
func isSuccessfulBusinessWrite(req *servicepb.Request, log *commonpb.Log) bool {
	action := req.GetApply().GetAction()
	if action == nil || log.GetPayload().GetApply().GetLog().GetData().GetOrderSkipped() != nil {
		return false
	}

	switch action.GetData().(type) {
	case *servicepb.LedgerAction_CreateTransaction,
		*servicepb.LedgerAction_ExecuteNumscript,
		*servicepb.LedgerAction_RevertTransaction,
		*servicepb.LedgerAction_AddMetadata,
		*servicepb.LedgerAction_DeleteMetadata:
		return true
	default:
		return false
	}
}

// recordIndexCreates advances the create frontier of every index this bulk
// created: the committed log sequence of the CreateIndex is the incarnation
// the readiness poller must prove each replica has folded before crediting a
// status report to it. The response log at index i pairs with
// bulk.Requests[i]. Caller holds c.mu.
func (c *Checker) recordIndexCreates(bulk oracle.Bulk, resp *servicepb.ApplyResponse) {
	logs := resp.GetLogs()
	for i, req := range bulk.Requests {
		if i >= len(logs) {
			break
		}

		ci := req.GetCreateIndex()
		if ci == nil || ci.GetId() == nil || logs[i].GetSequence() == 0 {
			continue
		}

		ledger := ci.GetLedger()
		if c.indexCreateSeq[ledger] == nil {
			c.indexCreateSeq[ledger] = map[string]uint64{}
		}

		c.indexCreateSeq[ledger][indexes.Canonical(ci.GetId())] = logs[i].GetSequence()
	}
}

// crossCheckCommit validates a committed bulk against the forward model
// (model.go). Bulks drain in log-sequence order, so c.modelState is this
// bulk's exact predecessor and the prediction is deterministic: the server
// committed the bulk, so the model must predict commit AND the identical
// post-commit volumes. A disagreement is a finding — the server accepted
// something the model rejects, or the volumes diverged. modelState advances
// only on agreement. Caller holds c.mu.
func (c *Checker) crossCheckCommit(bulk oracle.Bulk, resp *servicepb.ApplyResponse) {
	res := c.modelState.Apply(bulk)

	if !res.OK {
		dbgf("MODEL FINDING: ledgers=%s server committed but model rejects (%s): kinds=%s meta=%s",
			bulkLedgers(bulk), res.Reason, requestKinds(bulk), bulkMeta(bulk))
		assert.Unreachable("singleton_driver_model: model rejects a server-committed bulk", internal.Details{
			"ledgers": bulkLedgers(bulk),
			"reason":  res.Reason,
			"kinds":   requestKinds(bulk),
			"meta":    bulkMeta(bulk),
		})

		return
	}

	logs := resp.GetLogs()
	if !checkpointOrdersMatch(bulk, res.Orders, logs) {
		assert.Unreachable("singleton_driver_model: checkpoint commit outside model", internal.Details{"kinds": requestKinds(bulk), "logSeqs": logSeqs(logs)})

		return
	}
	if len(logs) != len(res.Orders) {
		assert.Unreachable("singleton_driver_model: committed log count mismatch", internal.Details{"expected": len(res.Orders), "actual": len(logs)})

		return
	}
	for i, order := range res.Orders {
		entry := logs[i].GetPayload().GetApply()
		if order.LogID != 0 && (entry.GetLog().GetId() != order.LogID || entry.GetLedgerName() != oracle.LedgerOf(bulk.Requests[i])) {
			assert.Unreachable("singleton_driver_model: committed ledger log identity mismatch", internal.Details{"order": i, "expected": order.LogID, "actual": entry.GetLog().GetId()})

			return
		}
		data := logs[i].GetPayload().GetApply().GetLog().GetData()
		if (data.GetOrderSkipped() != nil) != (order.Skipped != nil) ||
			(order.Skipped != nil && (data.GetOrderSkipped().GetReason() != order.Skipped.GetReason() || data.GetOrderSkipped().GetCode() != order.Skipped.GetCode() || !maps.Equal(data.GetOrderSkipped().GetFacts(), order.Skipped.GetFacts()))) {
			assert.Unreachable("singleton_driver_model: skipped-order response mismatch", internal.Details{"order": i, "expected": order.Skipped, "actual": data.GetOrderSkipped()})

			return
		}
		if mode := requestedEnforcementMode(bulk.Requests[i]); mode != nil {
			if data.GetUpdatedDefaultEnforcementMode() == nil || data.GetUpdatedDefaultEnforcementMode().GetEnforcementMode() != *mode {
				assert.Unreachable("singleton_driver_model: enforcement-mode response mismatch", internal.Details{"order": i, "expected": mode, "actual": data.GetUpdatedDefaultEnforcementMode()})

				return
			}
		}
	}
	for i, req := range bulk.Requests {
		var payload *commonpb.LogPayload
		if i < len(logs) {
			payload = logs[i].GetPayload()
		}
		if err := validateSavedNumscriptLog(res.Orders[i].SavedNumscript, payload); err != nil {
			assert.Unreachable("singleton_driver_model: saved numscript response mismatch", internal.Details{
				"ledger": oracle.LedgerOf(req),
				"error":  err.Error(),
			})

			return
		}
		if err := validateLifecycleLog(req, res.Orders[i].PreparedQueryLog, payload); err != nil {
			assert.Unreachable("singleton_driver_model: lifecycle response mismatch", internal.Details{
				"ledger": oracle.LedgerOf(req),
				"kind":   requestKinds(oracle.Bulk{Requests: []*servicepb.Request{req}}),
				"error":  err.Error(),
			})

			return
		}
	}
	for i, order := range res.Orders {
		if order.PCV == nil || i >= len(logs) {
			continue
		}

		// PCV rides on the transaction — CreatedTransaction.Transaction for a
		// create, RevertedTransaction.RevertTransaction for a revert — and is
		// part of every persisted transaction, so it is always present.
		data := logs[i].GetPayload().GetApply().GetLog().GetData()
		var serverPCV *commonpb.PostCommitVolumes
		switch {
		case data.GetCreatedTransaction() != nil:
			serverPCV = data.GetCreatedTransaction().GetTransaction().GetPostCommitVolumes()
		case data.GetRevertedTransaction() != nil:
			serverPCV = data.GetRevertedTransaction().GetRevertTransaction().GetPostCommitVolumes()
		default:
			continue
		}

		for key, vp := range order.PCV {
			gotIn, gotOut, ok := postCommitVolume(serverPCV, key)
			if !ok || vp.Input.Cmp(&gotIn) != 0 || vp.Output.Cmp(&gotOut) != 0 {
				dbgf("MODEL PCV MISMATCH: %s/%s model=(%s,%s) serverPresent=%v",
					key.Address, key.Asset, vp.Input.Dec(), vp.Output.Dec(), ok)
				assert.Unreachable("singleton_driver_model: model post-commit volume mismatch", internal.Details{
					"cell":     key.Address + "/" + key.Asset,
					"modelIn":  vp.Input.Dec(),
					"modelOut": vp.Output.Dec(),
				})

				return
			}
		}
	}

	// Check committed metadata writes against the server's response log: the
	// as-written values the server stored must match the model. Stored values are
	// verbatim — the declared type is applied only on read.
	for i, order := range res.Orders {
		if order.Meta == nil || i >= len(logs) {
			continue
		}

		gotSaved := responseMetaEffect(bulk.Requests[i], logs[i])

		if !metaMapEqual(order.Meta.Saved(), gotSaved) {
			dbgf("MODEL META SAVED MISMATCH: model=%s server=%s", renderMetaMap(order.Meta.Saved()), renderMetaMap(gotSaved))
			assert.Unreachable("singleton_driver_model: response metadata value mismatch", internal.Details{
				"ledger":      oracle.LedgerOf(bulk.Requests[i]),
				"kinds":       requestKinds(bulk),
				"meta":        bulkMeta(bulk),
				"modelSaved":  renderMetaMap(order.Meta.Saved()),
				"serverSaved": renderMetaMap(gotSaved),
			})

			return
		}
	}

	// droppedInBulk collects the (ledger, canonical) pairs earlier orders of
	// THIS bulk already removed, so a duplicate remove-field-type correctly
	// expects no second drop. The ledger is part of the key: one bulk can
	// remove the same (target, key) on several ledgers, and each ledger's
	// index is dropped independently.
	droppedInBulk := map[string]bool{}

	// Check the remaining write ops against their response logs: the assigned
	// transaction id and echoed reference/postings, and the schema / account-type
	// mutations. These are all LedgerApplyOrders, so their logs sit under the
	// apply payload alongside CreateTransaction. Each mismatch asserts at its own
	// callsite (Antithesis catalogues by callsite + literal).
	for i := range res.Orders {
		if i >= len(logs) {
			continue
		}

		req := bulk.Requests[i]
		data := logs[i].GetPayload().GetApply().GetLog().GetData()

		order := res.Orders[i]
		if order.Skipped != nil {
			continue
		}

		switch {
		case order.Revert != nil:
			rt := data.GetRevertedTransaction()
			revTx := rt.GetRevertTransaction()

			if revTx.GetId() != order.TxID {
				assert.Unreachable("singleton_driver_model: revert transaction id mismatch", internal.Details{
					"ledger":   oracle.LedgerOf(req),
					"modelId":  strconv.FormatUint(order.TxID, 10),
					"serverId": strconv.FormatUint(revTx.GetId(), 10),
				})

				return
			}

			if rt.GetRevertedTransactionId() != order.Revert.RevertedID() {
				assert.Unreachable("singleton_driver_model: reverted transaction id mismatch", internal.Details{
					"ledger":   oracle.LedgerOf(req),
					"modelId":  strconv.FormatUint(order.Revert.RevertedID(), 10),
					"serverId": strconv.FormatUint(rt.GetRevertedTransactionId(), 10),
				})

				return
			}

			if !postingsEqual(order.Revert.Postings(), revTx.GetPostings()) {
				assert.Unreachable("singleton_driver_model: revert postings mismatch", internal.Details{
					"ledger":   oracle.LedgerOf(req),
					"model":    renderPostings(order.Revert.Postings()),
					"returned": renderPostings(revTx.GetPostings()),
				})

				return
			}
			// The revert transaction's metadata is verified by reading its log
			// entry back (validateTransactionRead), not at commit.
		case order.TxID != 0:
			tx := data.GetCreatedTransaction().GetTransaction()
			ct := oracle.CreateOf(req)

			if tx.GetId() != order.TxID {
				assert.Unreachable("singleton_driver_model: transaction id mismatch", internal.Details{
					"ledger":   oracle.LedgerOf(req),
					"modelId":  strconv.FormatUint(order.TxID, 10),
					"serverId": strconv.FormatUint(tx.GetId(), 10),
				})

				return
			}

			if tx.GetReference() != ct.GetReference() {
				assert.Unreachable("singleton_driver_model: transaction reference mismatch", internal.Details{
					"ledger":    oracle.LedgerOf(req),
					"requested": ct.GetReference(),
					"returned":  tx.GetReference(),
				})

				return
			}

			if !postingsEqual(order.Postings, tx.GetPostings()) {
				dbgf("MODEL FINDING: ledger=%s postings mismatch: script=%q vars=%v model=%s returned=%s",
					oracle.LedgerOf(req), scriptText(c.modelState, req), scriptVars(ct), renderPostings(order.Postings), renderPostings(tx.GetPostings()))
				assert.Unreachable("singleton_driver_model: transaction postings mismatch", internal.Details{
					"ledger":   oracle.LedgerOf(req),
					"scripted": oracle.IsScripted(ct),
					"model":    renderPostings(order.Postings),
					"returned": renderPostings(tx.GetPostings()),
				})

				return
			}

			// The log echoes the caller's account metadata over whatever the
			// script set.
			if !accountMetaMapEqual(order.AccountMetadata, data.GetCreatedTransaction().GetAccountMetadata()) {
				assert.Unreachable("singleton_driver_model: transaction account-metadata mismatch", internal.Details{
					"ledger":   oracle.LedgerOf(req),
					"scripted": oracle.IsScripted(ct),
					"model":    len(order.AccountMetadata),
					"returned": len(data.GetCreatedTransaction().GetAccountMetadata()),
				})

				return
			}

			noteScriptCommit(bulk, i, ct, order)
		case order.MetadataOnly:
			updated := data.GetAccountMetadataUpdated()
			if updated == nil || !accountMetaMapEqual(order.AccountMetadata, updated.GetAccountMetadata()) {
				assert.Unreachable("singleton_driver_model: metadata-only execution response mismatch", internal.Details{
					"ledger":   oracle.LedgerOf(req),
					"model":    len(order.AccountMetadata),
					"returned": len(updated.GetAccountMetadata()),
					"kind":     serverLogKind(logs[i]),
				})

				return
			}

			emitCoverage(true, coverageMetadataOnlyMessage, internal.Details{"ledger": oracle.LedgerOf(req)})
		}

		// DeleteMetadata (account or transaction) echoes the deleted target and key
		// on its log; the deletion's effect is verified separately by reads.
		if dm := req.GetApply().GetAction().GetDeleteMetadata(); dm != nil {
			logDM := data.GetDeletedMetadata()
			if logDM.GetKey() != dm.GetKey() || metaTargetLabel(logDM.GetTarget()) != metaTargetLabel(dm.GetTarget()) {
				assert.Unreachable("singleton_driver_model: delete-metadata response mismatch", internal.Details{
					"ledger":    oracle.LedgerOf(req),
					"requested": metaTargetLabel(dm.GetTarget()) + "/" + dm.GetKey(),
					"returned":  metaTargetLabel(logDM.GetTarget()) + "/" + logDM.GetKey(),
				})

				return
			}
		}

		if !chartResponseMatches(req, data) {
			assert.Unreachable("singleton_driver_model: chart response mismatch", internal.Details{"order": i})

			return
		}
		switch r := req.GetType().(type) {
		case *servicepb.Request_SetMetadataFieldType:
			lg, rq := data.GetSetMetadataFieldType(), r.SetMetadataFieldType
			if lg.GetTargetType() != rq.GetTargetType() || lg.GetKey() != rq.GetKey() || lg.GetType() != rq.GetType() {
				assert.Unreachable("singleton_driver_model: set-field-type response mismatch", internal.Details{
					"ledger":    oracle.LedgerOf(req),
					"requested": fmt.Sprintf("tgt%d/%s=%v", rq.GetTargetType(), rq.GetKey(), rq.GetType()),
					"returned":  fmt.Sprintf("tgt%d/%s=%v", lg.GetTargetType(), lg.GetKey(), lg.GetType()),
				})

				return
			}

		case *servicepb.Request_RemoveMetadataFieldType:
			lg, rq := data.GetRemovedMetadataFieldType(), r.RemoveMetadataFieldType
			if lg.GetTargetType() != rq.GetTargetType() || lg.GetKey() != rq.GetKey() {
				assert.Unreachable("singleton_driver_model: remove-field-type response mismatch", internal.Details{
					"ledger":    oracle.LedgerOf(req),
					"requested": fmt.Sprintf("tgt%d/%s", rq.GetTargetType(), rq.GetKey()),
					"returned":  fmt.Sprintf("tgt%d/%s", lg.GetTargetType(), lg.GetKey()),
				})

				return
			}

			// A metadata index cannot outlive its field declaration: the server
			// reports the dropped index on the log exactly when one existed.
			// Compare against the pre-bulk model state, minus keys an earlier
			// order of this bulk already removed (the second remove is a no-op).
			canonical := indexes.Canonical(indexes.MetadataID(rq.GetTargetType(), rq.GetKey()))
			bulkKey := oracle.LedgerOf(req) + "\x00" + canonical
			earlierInBulk := droppedInBulk[bulkKey]
			hadIndex := false
			if exists, _ := c.modelState.Ledger(oracle.LedgerOf(req)).IndexState(canonical); exists && !earlierInBulk {
				hadIndex = true
			}
			droppedInBulk[bulkKey] = true

			if (lg.GetDroppedIndex() != nil) != hadIndex {
				assert.Unreachable("singleton_driver_model: remove-field-type dropped-index mismatch", internal.Details{
					"ledger":        oracle.LedgerOf(req),
					"key":           rq.GetKey(),
					"target":        rq.GetTargetType().String(),
					"canonical":     canonical,
					"modelHadIdx":   hadIndex,
					"serverDropped": lg.GetDroppedIndex() != nil,
					"modelIndexes":  modelIndexDump(c.modelState.Ledger(oracle.LedgerOf(req))),
					"earlierInBulk": earlierInBulk,
				})

				return
			}

			if lg.GetDroppedIndex() != nil && indexes.Canonical(lg.GetDroppedIndex()) != canonical {
				assert.Unreachable("singleton_driver_model: remove-field-type dropped wrong index", internal.Details{
					"ledger":   oracle.LedgerOf(req),
					"key":      rq.GetKey(),
					"returned": indexes.Canonical(lg.GetDroppedIndex()),
				})

				return
			}
		}
	}

	noteApplyCoverage(bulk, res)
	c.modelState = res.State

	// A committed retype of an indexed key opened (or chained onto) a serving
	// window in the fold above; arm its closure observation at this bulk's
	// frontier so the poller can prove the per-replica switch happened after
	// THIS retype, not a previous one.
	for _, req := range bulk.Requests {
		smft := req.GetSetMetadataFieldType()
		if smft == nil {
			continue
		}

		tt := smft.GetTargetType()
		if tt != commonpb.TargetType_TARGET_TYPE_ACCOUNT && tt != commonpb.TargetType_TARGET_TYPE_TRANSACTION {
			continue
		}

		ledger := oracle.LedgerOf(req)
		canonical := indexes.Canonical(indexes.MetadataID(tt, smft.GetKey()))

		if _, open := c.modelState.Ledger(ledger).RetypeWindow(canonical); open {
			c.noteRetypeCommit(ledger, canonical, maxLogSequence(resp.GetLogs()))
		}
	}
	learnTxStamps(&c.modelState, bulk, logs)
	c.learnLedgerLogSequences(bulk, logs)
	c.recordCommittedBulk(bulk, logs)

	// A committed keyed bulk is frozen in modelState; remember it (with the
	// sequences it committed at) so runReplay can re-send it and check the server
	// replays this same outcome.
	c.rememberReplayable(bulk, resp.GetLogs())
	c.recordCheckpoints(logs)
}

// learnTxStamps folds the server-stamped transaction dates from a committed
// bulk's response logs into the just-advanced model state (LearnTxStamps): the
// created/revert transaction's timestamp and inserted_at, and the reverted
// original's reverted_at (the compensating transaction's timestamp). Runs in
// the same critical section that advanced the state — the safety condition
// LearnTxStamps documents.
func learnTxStamps(gs *oracle.GlobalState, bulk oracle.Bulk, logs []*commonpb.Log) {
	for i := range min(len(bulk.Requests), len(logs)) {
		req, entryLog := bulk.Requests[i], logs[i] // #nosec G602 -- the loop bounds i by both slice lengths.

		ledger := oracle.LedgerOf(req)
		entry := entryLog.GetPayload().GetApply().GetLog()
		data := entry.GetData()

		// The log's date is the one part of the stream the model cannot
		// derive; its id is derived, so it is checked against the server
		// rather than copied from it.
		gs.LearnLogDate(ledger, entry.GetId(), entry.GetDate())

		switch {
		case data.GetCreatedTransaction() != nil:
			tx := data.GetCreatedTransaction().GetTransaction()
			gs.LearnTxStamps(ledger, tx.GetId(), tx.GetTimestamp(), tx.GetInsertedAt(), nil)
		case data.GetRevertedTransaction() != nil:
			rt := data.GetRevertedTransaction()
			revTx := rt.GetRevertTransaction()
			gs.LearnTxStamps(ledger, revTx.GetId(), revTx.GetTimestamp(), revTx.GetInsertedAt(), nil)
			gs.LearnTxStamps(ledger, rt.GetRevertedTransactionId(), nil, nil, revTx.GetTimestamp())
		}

		// The global stream freezes the transaction record it announces, so its
		// stamps are learned first.
		gs.LearnLogSequence(ledger, entry.GetId(), entryLog.GetSequence())
	}
}

// validateFailure accepts the observed failure of failedBulk iff some
// candidate base reproduces the observed error reason when failedBulk is applied
// to it under a verdict admission reached on that base or an earlier one of
// the same serialization — i.e. there is a serialization of the in-flight
// bulks under which the server would reject failedBulk exactly this way.
// Because failedBulk is applied fresh on each base, its own requests can never
// "explain" its own rejection. Caller holds c.mu.
func (c *Checker) validateFailure(maxTicket uint64, failedBulk oracle.Bulk, reqErr error) {
	if isUnobservedMirrorPromotion(failedBulk, reqErr) {
		facts, ok := internal.ErrorFacts(reqErr)
		if !ok {
			assert.Unreachable("singleton_driver_model: mirror promotion rejection lacks failure facts", internal.Details{})

			return
		}
		details, err := commonpb.NewFailureDetails(domain.ErrReasonMirrorNotCaughtUp, facts)
		if err != nil {
			assert.Unreachable("singleton_driver_model: mirror promotion rejection has invalid failure facts", internal.Details{"error": err.Error()})

			return
		}
		if err := commonpb.ValidateRequiredFailureFacts(details); err != nil {
			assert.Unreachable("singleton_driver_model: mirror promotion rejection lacks required failure facts", internal.Details{"error": err.Error()})

			return
		}
		c.recordRejection(failedBulk, domain.ErrReasonMirrorNotCaughtUp, details)
		emitCoverage(true, coveragePromotionMessage, internal.Details{"kinds": requestKinds(failedBulk)})
		dbgf("MODEL FAIL OK: unobserved mirror promotion rejected: %s", bulkLedgers(failedBulk))

		return
	}
	var (
		reason  string
		details *commonpb.FailureDetails
	)

	matched := false
	c.admittedBases(maxTicket, failedBulk, func(base oracle.GlobalState, verdicts []oracle.Admission) bool {
		for _, verdict := range verdicts {
			res := base.ApplyAdmitted(failedBulk, verdict)
			if !res.OK && rejectionServed(reqErr, res.Reason) && failureFactsMatch(reqErr, res.Details) {
				reason, details = res.Reason, res.Details
				matched = true

				return true
			}
		}

		return false
	})

	if matched {
		if reason == domain.ErrReasonLedgerDeleted {
			for _, req := range failedBulk.Requests {
				created := req.GetCreateLedger()
				if created == nil {
					continue
				}
				if _, pending := c.pendingDeleted[created.GetName()]; pending {
					emitCoverage(true, coverageDeletionMessage, internal.Details{"ledger": created.GetName()})
					delete(c.pendingDeleted, created.GetName())
				}
			}
		}
		invalidOptIn := reason == domain.ErrReasonValidation && bulkHasInvalidSkippableReason(failedBulk)
		emitCoverage(invalidOptIn, invalidSkipCoverageMessage, nil)
		// Admission refuses a misplaced creation before a proposal exists, so
		// the audit trail never records it.
		if reason != oracle.ReasonCheckpointOrderNotLast {
			c.recordRejection(failedBulk, reason, details)
		}
		emitCoverage(details != nil, coverageFailureFactsMessage, internal.Details{"reason": reason})
		// Coverage: each deliberately-triggered rejection branch must actually be
		// exercised — if one stops firing, the generator has stopped emitting that
		// shape and the branch is no longer tested.
		switch reason {
		case domain.ErrReasonCheckpointLimitReached:
			noteCheckpointCoverage(checkpointLimitCoverage)
		case oracle.ReasonCheckpointOrderNotLast:
			noteCheckpointCoverage(checkpointMisplacedCoverage)
		case domain.ErrReasonInsufficientFunds:
			assert.Reachable("singleton_driver_model: insufficient-funds rejection exercised", internal.Details{})
		case domain.ErrReasonMetadataLimitExceeded:
			assert.Reachable("singleton_driver_model: metadata-limit rejection exercised", internal.Details{})
		case domain.ErrReasonTransactionReferenceConflict:
			assert.Reachable("singleton_driver_model: reference-conflict rejection exercised", internal.Details{})
		case domain.ErrReasonVolumeOverflow:
			assert.Reachable("singleton_driver_model: volume-overflow rejection exercised", internal.Details{})
		case domain.ErrReasonValidation:
			assert.Reachable("singleton_driver_model: validation rejection exercised", internal.Details{})
		case domain.ErrReasonIdempotencyKeyConflict:
			assert.Reachable("singleton_driver_model: idempotency-conflict rejection exercised", internal.Details{})
		case domain.ErrReasonFilterCompilation:
			assert.Reachable("singleton_driver_model: malformed prepared-query filter refused at save", internal.Details{})
		case domain.ErrReasonNumscriptParseError:
			assert.Reachable("singleton_driver_model: numscript parse error refused", internal.Details{})
		case domain.ErrReasonNumscriptCompileError:
			assert.Reachable("singleton_driver_model: numscript compile error refused", internal.Details{})
		case domain.ErrReasonNumscriptExecutionError:
			assert.Reachable("singleton_driver_model: numscript execution error refused", internal.Details{})
		case domain.ErrReasonNumscriptNotFound:
			assert.Reachable("singleton_driver_model: unknown numscript reference refused", internal.Details{})
		case domain.ErrReasonNumscriptVersionAlreadyExists:
			assert.Reachable("singleton_driver_model: numscript version collision refused", internal.Details{})
		case domain.ErrReasonNumscriptInvalidVersion:
			assert.Reachable("singleton_driver_model: malformed numscript version refused", internal.Details{})
		}

		dbgf("MODEL FAIL OK: ledgers=%s kinds=%s explained by %s", bulkLedgers(failedBulk), requestKinds(failedBulk), reason)

		return
	}

	// What the model makes of the same bulk on the drained (committed-prefix)
	// state — surfaced so the finding says why the model disagreed (a different
	// reject reason, or OK meaning the model thought it would commit).
	mres := c.modelState.Apply(failedBulk)
	modelReason := mres.Reason
	if mres.OK {
		modelReason = "OK"
	}

	postings, modelTypes, buffered := c.failureDiag(failedBulk, maxTicket)

	dbgf("MODEL FAIL FINDING: ledgers=%s kinds=%s postings=%s modelReason=%s modelTypes=%s %s err=%v", bulkLedgers(failedBulk), requestKinds(failedBulk), postings, modelReason, modelTypes, buffered, reqErr)
	assert.Unreachable("singleton_driver_model: bulk failure not explained by any serialization", internal.Details{
		"ledgers":     bulkLedgers(failedBulk),
		"error":       reqErr.Error(),
		"kinds":       requestKinds(failedBulk),
		"postings":    postings,
		"modelReason": modelReason,
		"modelTypes":  modelTypes,
		"buffered":    buffered,
	})
}

// rejectionServed reports whether err is the rejection reason names. A
// misplaced checkpoint creation is served as a bare InvalidArgument.
func rejectionServed(err error, reason string) bool {
	if reason == oracle.ReasonCheckpointOrderNotLast {
		return status.Code(err) == codes.InvalidArgument && internal.ErrorReason(err) == ""
	}

	return internal.HasErrorReason(err, reason)
}

// failureFactsMatch reports whether a rejection's ErrorInfo metadata is the
// facts of the predicted details. Without predicted details only the reason is
// judged.
func failureFactsMatch(err error, details *commonpb.FailureDetails) bool {
	if details == nil {
		return true
	}

	served, ok := internal.ErrorFacts(err)
	want := commonpb.FailureDetailsFacts(details)

	return ok && len(served) == len(want) && maps.Equal(served, want)
}

// validateEmptyCommit handles a successful Apply that returned no committed log
// (no sequenced entry). This is always a finding: the server assigns a log
// sequence to every committed order — transaction or chart op (ProcessOrders) —
// and the model never accepts a bulk that commits nothing (a transaction always
// moves world's volume; add-existing and remove-missing both fail). So a success
// with no log means the server committed, or reported committing, without
// returning the log reference the checker needs to linearize the bulk. Caller
// holds c.mu.
func (c *Checker) validateEmptyCommit(bulk oracle.Bulk) {
	dbgf("BULK OK (empty): ledgers=%s kinds=%s", bulkLedgers(bulk), requestKinds(bulk))

	assert.Unreachable("singleton_driver_model: successful bulk returned no committed log", internal.Details{
		"ledgers": bulkLedgers(bulk),
		"kinds":   requestKinds(bulk),
	})
}

// matchesModel reports whether some candidate base satisfies matcher; label names
// the read kind for debug logging. The read is registered outstanding for its
// whole window (registerRead/finishRead), so modelState stays at or behind the
// prefix the read saw (see tryDrain); candidateBases then folds only the bulks
// dispatched no later than maxTicket — the ticket high-water when the read
// returned — to enumerate what the server could have returned. The caller asserts
// on a false result — each assert needs its own callsite with a literal message
// for Antithesis cataloguing, so this helper never asserts. Acquires c.mu.
func (c *Checker) matchesModel(maxTicket uint64, label string, matcher func(oracle.GlobalState) bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	matched := false
	c.candidateBases(maxTicket, func(base oracle.GlobalState) bool {
		matched = matcher(base)

		return matched
	})

	if matched {
		dbgf("%s OK", label)
	} else {
		dbgf("%s FINDING", label)
	}

	return matched
}

func liveLedgerState(base oracle.GlobalState, ledger string) (oracle.LedgerState, bool) {
	if !ledgerIsLive(base, ledger) {
		return oracle.LedgerState{}, false
	}

	return base.Ledger(ledger), true
}

// validateAccountRead checks one GetAccount snapshot against the model: the read
// is legal iff some candidate base holds both the picked (gotIn, gotOut, found)
// volume cell and exactly the server's metadata for the address. Both must hold
// on the SAME base — the read is one atomic snapshot.
//
// A served account also carries its lifetime's dates (accountDatesMatch); a
// NotFound carries none to check. Only live reads feed the cross-read date
// history: a checkpoint can serve an earlier lifetime of the address.
func (c *Checker) validateAccountRead(at readAt, ledger, addr, asset string, serverVols map[assetColor]oracle.VolumePair, wellFormed bool, serverMeta map[string]*commonpb.MetadataValue, found, collapsed bool, acct *commonpb.Account) {
	if wellFormed && c.matchesRead(at, "READ", func(base oracle.GlobalState) bool {
		ls, live := liveLedgerState(base, ledger)
		if !live {
			return !found
		}
		if found && !accountDatesMatch(ls.Incarnation(addr), acct) {
			return false
		}

		return accountVolumesMatch(ls, addr, serverVols, collapsed) && metadataMatches(ls, addr, serverMeta)
	}) {
		if found && at.checkpoint == 0 {
			c.observeAccountDates(at.maxTicket, ledger, acct)
		}

		return
	}

	assert.Unreachable("singleton_driver_model: account read outside model", internal.Details{
		"checkpoint":  at.checkpoint,
		"ledger":      ledger,
		"address":     addr,
		"asset":       asset,
		"serverVols":  renderVolumeSet(serverVols),
		"wellFormed":  wellFormed,
		"serverMeta":  renderMetaMap(serverMeta),
		"modelMeta":   c.modelAccountMetaDump(ledger, addr),
		"serverDates": renderAccountDates(acct),
		"modelLife":   c.modelIncarnationDump(ledger, addr),
	})
}

// assetColor identifies one (asset, color) bucket of an account's volume list.
// Color "" is the uncolored bucket, which segregates from every colored one.
type assetColor struct{ Asset, Color string }

func (k assetColor) String() string { return k.Asset + "|" + k.Color }

// accountVolumesMatch reports whether ls holds exactly the returned volume set
// for addr — same buckets, same cumulative volumes. GetAccount returns the
// account's whole volume set in one linearizable snapshot, so a returned cell
// the base lacks (a ghost row under ANY (asset, color), e.g. a stranded
// zero-balance row the base's purge sweep removed) and a base cell the server
// omitted are both mismatches. Seeks to addr's key range — O(log n + cells of
// addr), not a table walk (this runs per candidate base).
func accountVolumesMatch(ls oracle.LedgerState, addr string, got map[assetColor]oracle.VolumePair, collapsed bool) bool {
	want := map[assetColor]oracle.VolumePair{}

	for k, vp := range ls.Volumes().From(oracle.VolumeKey{Address: addr}) {
		if k.Address != addr {
			break
		}

		key := assetColor{Asset: k.Asset, Color: k.Color}
		if collapsed {
			// Every colour of an asset is summed into the uncolored bucket.
			key = assetColor{Asset: k.Asset}
		}

		acc := want[key]
		acc.Input.Add(&acc.Input, &vp.Input)
		acc.Output.Add(&acc.Output, &vp.Output)
		want[key] = acc
	}

	if len(want) != len(got) {
		return false
	}

	for key, vp := range want {
		g, ok := got[key]
		if !ok || g.Input.Cmp(&vp.Input) != 0 || g.Output.Cmp(&vp.Output) != 0 {
			return false
		}
	}

	return true
}

// metadataMatches reports whether ls holds exactly serverMeta for addr — same
// keys, same verbatim values. Reads surface the stored value as-written; the
// declared type is an index hint, not applied on read.
func metadataMatches(ls oracle.LedgerState, addr string, serverMeta map[string]*commonpb.MetadataValue) bool {
	modelMeta := ls.AccountMetadata(addr)
	if len(modelMeta) != len(serverMeta) {
		return false
	}

	for k, v := range modelMeta {
		sv, ok := serverMeta[k]
		if !ok || oracle.MetaValueString(sv) != oracle.MetaValueString(v) {
			return false
		}
	}

	return true
}

// validateLedgerRead checks one GetLedger snapshot against the model: legal iff
// some candidate base holds the whole LedgerInfo (see ledgerInfoMatches) — the
// read is one atomic snapshot. The identity is pinned to what the ledger's
// creation reported, as for a listing row.
func (c *Checker) validateLedgerRead(at readAt, ledger string, info *commonpb.LedgerInfo) {
	if violation := ledgerInfoStructureViolation(info); violation != "" {
		assert.Unreachable("singleton_driver_model: served ledger is malformed", internal.Details{
			"checkpoint": at.checkpoint,
			"ledger":     ledger,
			"violation":  violation,
		})

		return
	}

	if info.GetName() == ledger && c.matchesRead(at, "LEDGER", func(base oracle.GlobalState) bool {
		return ledgerInfoMatches(base, info)
	}) {
		if diverged := c.ledgerIdentityViolation([]*commonpb.LedgerInfo{info}); diverged != "" {
			assert.Unreachable("singleton_driver_model: served ledger identity is not the one creation reported", internal.Details{
				"checkpoint": at.checkpoint,
				"ledger":     diverged,
				"servedId":   info.GetId(),
				"createdAt":  info.GetCreatedAt().String(),
			})
		}

		return
	}

	assert.Unreachable("singleton_driver_model: ledger read outside model", internal.Details{
		"checkpoint":   at.checkpoint,
		"ledger":       ledger,
		"servedName":   info.GetName(),
		"serverMeta":   renderMetaMap(info.GetMetadata()),
		"modelMeta":    c.modelLedgerMetaDump(ledger),
		"serverChart":  renderChart(info.GetAccountTypes()),
		"modelChart":   c.modelChartDump(ledger),
		"serverSchema": renderSchema(info.GetMetadataSchema()),
		"modelSchema":  c.modelSchemaDump(ledger),
		"serverMode":   info.GetMode().String(),
	})
}

// validateLedgerNotFound accepts NotFound only when some legal serialization
// has not created the ledger yet or has already deleted it.
func (c *Checker) validateLedgerNotFound(at readAt, ledger, operation string) {
	if c.matchesRead(at, operation+" NOT_FOUND", func(base oracle.GlobalState) bool {
		lc, exists := base.Lifecycle(ledger)

		return !exists || lc.Deleted
	}) {
		return
	}

	assert.Unreachable("singleton_driver_model: ledger-scoped read returned unexplained NotFound", internal.Details{
		"ledger":     ledger,
		"operation":  operation,
		"checkpoint": at.checkpoint,
	})
}

// chartMatches reports whether ls's chart equals the server's account types
// exactly — same names, patterns, and segment constraints.
func chartMatches(ls oracle.LedgerState, serverTypes map[string]*commonpb.AccountType) bool {
	if ls.Types().Len() != len(serverTypes) {
		return false
	}

	for name, t := range ls.Types().All() {
		st, ok := serverTypes[name]
		if !ok || st.GetPattern() != t.Pattern ||
			!oracle.SegmentTypesEqual(st.GetSegmentTypes(), t.SegmentTypes) {
			return false
		}
	}

	return true
}

// ledgerMetaMatches reports whether ls's ledger metadata equals serverMeta
// exactly — same keys, same verbatim values. Reads surface the stored value
// as-written; the declared type is an index hint, not applied on read.
func ledgerMetaMatches(ls oracle.LedgerState, serverMeta map[string]*commonpb.MetadataValue) bool {
	if ls.LedgerMeta().Len() != len(serverMeta) {
		return false
	}

	for k, v := range ls.LedgerMeta().All() {
		sv, ok := serverMeta[k]
		if !ok || oracle.MetaValueString(sv) != oracle.MetaValueString(v) {
			return false
		}
	}

	return true
}

// validateTransactionRead checks one GetTransaction observation — a returned
// transaction, or NotFound when found is false — against the model: legal iff
// some candidate base's log agrees at that id. Either the base holds a
// transaction there matching the server's (id, reference, reverted flag,
// postings, and whole metadata map), or, for NotFound, the base has not assigned
// that id yet. The id is probed up to the dispatched frontier, so it may land on
// a committed tx, an in-flight one, or an unassigned id; candidateBases
// enumerates the serializations. This is the only path that reads accumulated
// transaction metadata back (create/add/overwrite/delete/revert), so a divergent
// stored projection with correct per-write echoes — the ledger-metadata
// cross-routing bug class — is caught here for transactions.
func (c *Checker) validateTransactionRead(at readAt, ledger string, id uint64, serverTx *commonpb.Transaction, found bool) {
	if c.matchesRead(at, "TXREAD", func(base oracle.GlobalState) bool {
		ls, live := liveLedgerState(base, ledger)
		if !live {
			return !found
		}
		txs := ls.Txs()
		index, ok := modelTxIndex(id, txs.Len())
		if !ok {
			return !found // no tx at this id in this base: consistent only with NotFound
		}
		if !found {
			return false // base has a tx at this id, but the server returned NotFound
		}

		return txRecordMatches(txs.Get(index), serverTx)
	}) {
		return
	}

	assert.Unreachable("singleton_driver_model: transaction read outside model", internal.Details{
		"checkpoint":    at.checkpoint,
		"ledger":        ledger,
		"id":            id,
		"found":         found,
		"serverRef":     serverTx.GetReference(),
		"serverRev":     serverTx.GetReverted(),
		"serverRevBy":   serverTx.GetRevertedByTransaction(),
		"serverReverts": serverTx.GetRevertsTransaction(),
		"serverMeta":    renderMetaMap(serverTx.GetMetadata()),
		"modelTx":       c.modelTxDump(ledger, id),
	})
}

// validateSchemaRead checks one GetMetadataSchemaStatus snapshot against the
// model: legal iff some candidate base's declared field types — per target,
// key-for-key — exactly match the server's. Field types are declared only by
// SetMetadataFieldType and by initial_schema at ledger creation, both tracked by
// the model, so this is the read-back that verifies the declared-schema
// projection rather than just the per-op response echo.
func (c *Checker) validateSchemaRead(maxTicket uint64, ledger string, acct, txn, ldg map[string]*servicepb.MetadataFieldStatus) {
	if c.matchesModel(maxTicket, "SCHEMA", func(base oracle.GlobalState) bool {
		ls, live := liveLedgerState(base, ledger)
		if !live {
			return false
		}

		return fieldTypesMatch(ls.AccountFieldTypes(), acct) &&
			fieldTypesMatch(ls.TransactionFieldTypes(), txn) &&
			fieldTypesMatch(ls.LedgerFieldTypes(), ldg)
	}) {
		return
	}

	assert.Unreachable("singleton_driver_model: metadata schema read outside model", internal.Details{
		"ledger":       ledger,
		"serverAcct":   len(acct),
		"serverTxn":    len(txn),
		"serverLedger": len(ldg),
		"modelSchema":  c.modelSchemaDump(ledger),
	})
}

// fieldTypesMatch reports whether the model's declared field types equal the
// server's for one target — same keys, same declared type.
func fieldTypesMatch(model oracle.Map[string, commonpb.MetadataType], server map[string]*servicepb.MetadataFieldStatus) bool {
	if model.Len() != len(server) {
		return false
	}

	for k, t := range model.All() {
		st, ok := server[k]
		if !ok || st.GetDeclaredType() != t {
			return false
		}
	}

	return true
}

// responseMetaEffect extracts the server's stored (as-written) values for a
// committed metadata write from its response log, dispatching on the request
// type. Returns nil for non-metadata requests and for deletes, whose log carries
// only the target and key (validated through subsequent reads).
func responseMetaEffect(req *servicepb.Request, log *commonpb.Log) (saved map[string]*commonpb.MetadataValue) {
	switch r := req.GetType().(type) {
	case *servicepb.Request_Apply:
		data := log.GetPayload().GetApply().GetLog().GetData()
		switch r.Apply.GetAction().GetData().(type) {
		case *servicepb.LedgerAction_CreateTransaction, *servicepb.LedgerAction_ExecuteNumscript:
			return data.GetCreatedTransaction().GetTransaction().GetMetadata()
		case *servicepb.LedgerAction_AddMetadata:
			return data.GetSavedMetadata().GetMetadata()
		}
	case *servicepb.Request_SaveLedgerMetadata:
		return log.GetPayload().GetSavedLedgerMetadata().GetMetadata()
	}

	return nil
}

// postingsEqual reports whether two posting lists match field-for-field
// (source, destination, asset, amount).
func postingsEqual(a, b []*commonpb.Posting) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		var x, y uint256.Int
		a[i].GetAmount().IntoUint256(&x)
		b[i].GetAmount().IntoUint256(&y)

		if a[i].GetSource() != b[i].GetSource() ||
			a[i].GetDestination() != b[i].GetDestination() ||
			a[i].GetAsset() != b[i].GetAsset() ||
			a[i].GetColor() != b[i].GetColor() ||
			!x.Eq(&y) {
			return false
		}
	}

	return true
}

// renderPostings formats a posting list for assertion details.
func renderPostings(ps []*commonpb.Posting) string {
	out := ""
	for _, p := range ps {
		var amt uint256.Int
		p.GetAmount().IntoUint256(&amt)
		if out != "" {
			out += ","
		}
		out += p.GetSource() + "->" + p.GetDestination() + ":" + amt.Dec() + p.GetAsset() + "|" + p.GetColor()
	}

	return "[" + out + "]"
}

// metaMapEqual reports whether two metadata maps hold the same keys and the same
// type-tagged values.
func metaMapEqual(a, b map[string]*commonpb.MetadataValue) bool {
	if len(a) != len(b) {
		return false
	}

	for k, v := range a {
		bv, ok := b[k]
		if !ok || oracle.MetaValueString(v) != oracle.MetaValueString(bv) {
			return false
		}
	}

	return true
}

// accountMetaMapEqual reports whether two account-metadata maps (address -> map)
// hold the same addresses and, per address, the same metadata.
func accountMetaMapEqual(a, b map[string]*commonpb.MetadataMap) bool {
	if len(a) != len(b) {
		return false
	}

	for addr, am := range a {
		bm, ok := b[addr]
		if !ok || !metaMapEqual(am.GetValues(), bm.GetValues()) {
			return false
		}
	}

	return true
}

// postCommitVolume extracts (input, output) for one cell from a server response,
// parsing the decimal-string volumes into uint256 — the ledger's native volume
// type. The cell is addressed by (account, asset, color), so a bucket the key
// does not name is not a match. ok is false when the cell is absent or the
// values don't parse.
func postCommitVolume(pcv *commonpb.PostCommitVolumes, key oracle.VolumeKey) (in, out uint256.Int, ok bool) {
	byAsset, found := pcv.GetVolumesByAccount()[key.Address]
	if !found {
		return in, out, false
	}

	var vol *commonpb.Volumes
	for _, entry := range byAsset.GetVolumes() {
		if entry.GetAsset() == key.Asset && entry.GetColor() == key.Color {
			vol = entry.GetVolumes()

			break
		}
	}

	if vol == nil {
		return in, out, false
	}

	if vol.GetInput() == nil || vol.GetOutput() == nil {
		return in, out, false
	}
	if err := in.SetFromDecimal(vol.GetInput().DecimalString()); err != nil {
		return in, out, false
	}
	if err := out.SetFromDecimal(vol.GetOutput().DecimalString()); err != nil {
		return in, out, false
	}

	return in, out, true
}
