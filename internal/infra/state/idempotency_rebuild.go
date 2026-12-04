package state

import (
	"errors"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// IdempotencyValueFromAudit re-derives the frozen idempotency value a keyed
// proposal wrote, from its (chain-verified) audit entry and items. ok is false
// when the proposal froze nothing under its key: an all-replay success (no log
// produced), a non-freezable (retryable/internal) failure, or an
// IDEMPOTENCY_KEY_CONFLICT (a rejection of a reuse, which never overwrites the
// existing outcome) — none of these write SubIdempKeys. The proposal hash is
// recomputed from the audit orders, reusing the FSM's hashing so it is
// byte-identical to what was frozen at apply time.
//
// Shared by the integrity checker (which compares it against the stored
// projection) and the backup restore path (which persists it via
// SaveIdempotencyKey), so the two never diverge.
func IdempotencyValueFromAudit(entry *auditpb.AuditEntry, items []*auditpb.AuditItem) (*commonpb.IdempotencyKeyValue, bool) {
	value, ok, _ := IdempotencyValueFromAuditStream(entry, func(visit func(*auditpb.AuditItem) error) error {
		for _, item := range items {
			if err := visit(item); err != nil {
				return err
			}
		}

		return nil
	})

	// This in-memory visitor cannot report an I/O error.
	return value, ok
}

// IdempotencyValueFromAuditStream rebuilds the same outcome without retaining
// the authenticated order bodies. visit is called only for a frozen outcome.
func IdempotencyValueFromAuditStream(entry *auditpb.AuditEntry, visit func(func(*auditpb.AuditItem) error) error) (*commonpb.IdempotencyKeyValue, bool, error) {
	var value *commonpb.IdempotencyKeyValue
	switch out := entry.GetOutcome().(type) {
	case *auditpb.AuditEntry_Failure:
		reason := out.Failure.GetReason()

		// A conflict (reused key + different body) freezes nothing: the FSM's gate
		// only produces it when a LIVE prior outcome exists, and
		// recordIdempotencyFailure never overwrites that prior. So it is never a
		// stored outcome — skip it. The hash-chain-bound audit reason already
		// records whether a reuse hit a live prior (conflict) or executed fresh
		// (a normal reason), so no expiry re-derivation is needed to tell them
		// apart.
		if reason == commonpb.ErrorReason_ERROR_REASON_IDEMPOTENCY_KEY_CONFLICT {
			return nil, false, nil
		}

		if !domain.IsFreezableFailure(domain.KindForReason(reason)) {
			return nil, false, nil
		}

		value = &commonpb.IdempotencyKeyValue{
			CreatedAt: entry.GetTimestamp().GetData(),
			ExpiresAt: entry.GetIdempotency().GetExpiresAt(),
			Failure: &commonpb.IdempotencyFailure{
				Details: out.Failure.GetDetails(),
			},
		}

	case *auditpb.AuditEntry_Success:
		maxSeq := out.Success.GetMaxLogSequence()
		if maxSeq == 0 {
			return nil, false, nil
		}

		minSeq := out.Success.GetMinLogSequence()

		value = &commonpb.IdempotencyKeyValue{
			FirstLogSequence: minSeq,
			LogCount:         uint32(maxSeq - minSeq + 1), // #nosec G115 -- The chain-verified audit outcome supplies the log bounds of one keyed proposal.
			CreatedAt:        entry.GetTimestamp().GetData(),
			ExpiresAt:        entry.GetIdempotency().GetExpiresAt(),
		}

	default:
		return nil, false, nil
	}
	var err error
	value.Hash, err = recomputeProposalHash(visit)
	if err != nil {
		return nil, false, err
	}

	return value, true, nil
}

// recomputeProposalHash re-derives a proposal's idempotency hash from its
// persisted audit orders, reusing the FSM's hashing so the result is
// byte-identical to what was frozen. The orders round-trip from the chain-bound
// serialized_order bytes; a corrupt order would already have broken the audit
// chain during verification, so a nil here only forces a loud hash mismatch.
func recomputeProposalHash(visit func(func(*auditpb.AuditItem) error) error) ([]byte, error) {
	invalidOrder := errors.New("undecodable audit order")
	stopped := errors.New("audit order hash consumer stopped")
	var readErr error
	digest := processing.HashOrderStream(func(yield func(*raftcmdpb.Order) bool) {
		readErr = visit(func(item *auditpb.AuditItem) error {
			order := &raftcmdpb.Order{}
			if err := order.UnmarshalVT(item.GetSerializedOrder()); err != nil {
				return invalidOrder
			}
			if !yield(order) {
				return stopped
			}

			return nil
		})
	})
	if errors.Is(readErr, invalidOrder) {
		return nil, nil
	}

	return digest, readErr
}
