package check

import (
	"context"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/application/check/auditreplay"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// authenticatedAuditItems is only called after the header, row hashes and
// caller attribution have been verified against the pinned snapshot.
func authenticatedAuditItems(ctx context.Context, rows *auditItemStream, seq uint64, items []*auditpb.AuditItem, buffered bool) auditItemVisit {
	return func(visit func(*auditpb.AuditItem) error) error {
		consume := func(item *auditpb.AuditItem) error {
			if err := ctx.Err(); err != nil {
				return err
			}

			return visit(item)
		}
		if !buffered {
			if err := rows.Visit(seq, consume); err != nil {
				return fmt.Errorf("reading authenticated audit items for sequence %d: %w", seq, err)
			}

			return nil
		}
		for _, item := range items {
			if err := consume(item); err != nil {
				return err
			}
		}

		return nil
	}
}

func decodeAuditOrder(item *auditpb.AuditItem) *raftcmdpb.Order {
	order := &raftcmdpb.Order{}
	if err := order.UnmarshalVT(item.GetSerializedOrder()); err != nil {
		return nil
	}

	return order
}

// Keep the decoded fast path only for groups whose serialized rows fit in
// the hash buffer. Oversized groups decode the current order on each pass.
func authenticatedAuditOrders(visit auditItemVisit, bufferedItems int) func(func(*auditpb.AuditItem, *raftcmdpb.Order) error) error {
	decoded := make([]*raftcmdpb.Order, 0, bufferedItems)

	return func(consume func(*auditpb.AuditItem, *raftcmdpb.Order) error) error {
		index := 0

		return visit(func(item *auditpb.AuditItem) error {
			var order *raftcmdpb.Order
			switch {
			case index < len(decoded):
				order = decoded[index]
			case index < bufferedItems:
				order = decodeAuditOrder(item)
				decoded = append(decoded, order)
			default:
				order = decodeAuditOrder(item)
			}
			index++

			return consume(item, order)
		})
	}
}

func replayAuthenticatedAuditProposal(
	ctx context.Context,
	entry *auditpb.AuditEntry,
	success *auditpb.AuditSuccess,
	visit func(func(*auditpb.AuditItem, *raftcmdpb.Order) error) error,
	replayer *auditreplay.Replayer,
	chainBound *chainBoundState,
	folds chainVerifierFolds,
	lastExpectedLogSequence *uint64,
	callback func(*servicepb.CheckStoreEvent),
) error {
	minSeq, maxSeq := success.GetMinLogSequence(), success.GetMaxLogSequence()
	clear(chainBound.speculativeCreateTxIDs)
	folded := make(map[uint64]struct{})
	var invalidOrder bool
	var sequences []uint64
	if err := visit(func(item *auditpb.AuditItem, order *raftcmdpb.Order) error {
		seq := item.GetLogSequence()
		if seq != 0 && seq >= minSeq && seq <= maxSeq {
			sequences = append(sequences, seq)
		}
		if !invalidOrder && order.GetType() == nil {
			callback(errorEvent(
				servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH,
				fmt.Sprintf("audit entry %d item %d has no decodable order type; final ledger policy and boundary verification is incomplete", entry.GetSequence(), item.GetOrderIndex()),
				seq, "", "", "",
			))
			invalidOrder = true
		}
		if order == nil {
			return nil
		}

		return foldExpectedSkippable(item, order, minSeq, maxSeq, nil, chainBound, folded)
	}); err != nil {
		return fmt.Errorf("rebuild chain-bound state: %w", err)
	}
	folds.bounds.observeSuccess(entry, sequences)
	_, replaySound := folds.bounds.auditedBound()

	// Reconcile only after the proposal commits. Keep one log lookup per
	// sequence, including for historical items that refer to an earlier log.
	var replayed map[uint64]*commonpb.Log
	if replaySound && !invalidOrder {
		stop := errors.New("stop reading authenticated orders")
		logs, err := replayer.ReplayStream(entry.GetTimestamp(), func(yield func(*raftcmdpb.Order) bool) error {
			err := visit(func(item *auditpb.AuditItem, order *raftcmdpb.Order) error {
				if order.GetType() == nil {
					return fmt.Errorf("authenticated order %d became undecodable", item.GetOrderIndex())
				}
				if !yield(order) {
					return stop
				}

				return nil
			})
			if errors.Is(err, stop) {
				return nil
			}

			return err
		}, entry.GetRequiredCapabilities()...)
		if err != nil {
			return fmt.Errorf("replaying chain-verified audit entry %d: %w", entry.GetSequence(), err)
		}
		replayed = make(map[uint64]*commonpb.Log, len(logs))
		for _, log := range logs {
			seq := log.GetSequence()
			if seq <= *lastExpectedLogSequence {
				return fmt.Errorf("invariant: audit replay produced log sequence %d after %d", seq, *lastExpectedLogSequence)
			}
			*lastExpectedLogSequence = seq
			replayed[seq] = log
		}
	} else {
		// An incomplete replay cannot substantiate final ledger policy.
		folds.ledgerPolicy.liveTruncated = true
	}

	return visit(func(item *auditpb.AuditItem, order *raftcmdpb.Order) error {
		seq := item.GetLogSequence()
		if replayed != nil {
			if err := reconcileReplayedAuditOrder(seq, order, replayed[seq], chainBound); err != nil {
				return err
			}
		} else if err := markUnreplayedAuditOrder(seq, order, chainBound); err != nil {
			return err
		}

		// Only fold the current proposal's fresh logs. A legacy reference to
		// a prior registration must not undo an intervening revocation.
		if seq == 0 || seq < minSeq || seq > maxSeq {
			return nil
		}
		if order == nil {
			return fmt.Errorf("invariant: decoding chain-verified order from audit item at log %d", seq)
		}
		if err := folds.signing.applyOrder(ctx, order); err != nil {
			return err
		}

		return folds.ledgerMetadata.applyOrder(order)
	})
}
