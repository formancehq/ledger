package indexes

import (
	"fmt"
	"maps"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// readCreationOrders validates the detail before callers use the number or
// types of orders as negative evidence. Even a batch of an unexpected shape
// must carry the complete ordered items it claims to contain.
func readCreationOrders(entry *auditpb.AuditEntry) ([]*raftcmdpb.Order, error) {
	items := entry.GetItems()
	if len(items) != int(entry.GetOrderCount()) {
		return nil, fmt.Errorf("creation audit %d has incomplete order evidence: expected %d items, received %d", entry.GetSequence(), entry.GetOrderCount(), len(items))
	}
	orders := make([]*raftcmdpb.Order, 0, len(items))
	targets := make(map[string]struct{})
	for position, item := range items {
		order, err := decodeCreationOrder(entry.GetSequence(), item)
		if err != nil {
			return nil, err
		}
		if item.GetOrderIndex() != uint32(position) {
			return nil, fmt.Errorf("creation audit %d has incomplete log evidence at order %d: unexpected order position", entry.GetSequence(), position)
		}
		orders = append(orders, order)
		if target := order.GetLedgerScoped().GetLedger(); target != "" {
			targets[target] = struct{}{}
		}
	}
	// The FSM stores the distinct ledger-scoped targets in sorted order.
	// System-scoped orders do not contribute a target.
	if !slices.Equal(entry.GetLedgers(), slices.Sorted(maps.Keys(targets))) {
		return nil, fmt.Errorf("creation audit %d ledger targets disagree with its orders", entry.GetSequence())
	}

	return orders, nil
}

// decodeCreationOrder distinguishes unreadable evidence from a decoded order
// that does not prove ownership. Protobuf accepts empty bytes as an empty message.
func decodeCreationOrder(sequence uint64, item *auditpb.AuditItem) (*raftcmdpb.Order, error) {
	if item == nil || len(item.GetSerializedOrder()) == 0 {
		return nil, fmt.Errorf("creation audit %d has incomplete order evidence", sequence)
	}
	order := &raftcmdpb.Order{}
	if err := order.UnmarshalVT(item.GetSerializedOrder()); err != nil {
		return nil, fmt.Errorf("decoding creation audit %d: %w", sequence, err)
	}
	if order.GetType() == nil {
		return nil, fmt.Errorf("creation audit %d has incomplete order evidence: missing order type", sequence)
	}
	if _, ok := order.GetType().(*raftcmdpb.Order_SystemScoped); ok && order.GetSystemScoped().GetPayload() == nil {
		return nil, fmt.Errorf("creation audit %d has incomplete order evidence: missing system operation", sequence)
	}

	if ledger, ok := order.GetType().(*raftcmdpb.Order_LedgerScoped); ok {
		target := ledger.LedgerScoped.GetLedger()
		if target == "" {
			return nil, fmt.Errorf("creation audit %d has incomplete order evidence: missing ledger target", sequence)
		}
		if err := domain.ValidateLedgerName(target); err != nil {
			return nil, fmt.Errorf("creation audit %d has invalid ledger target: %w", sequence, err)
		}
		switch payload := ledger.LedgerScoped.GetPayload().(type) {
		case nil:
			return nil, fmt.Errorf("creation audit %d has incomplete order evidence: missing ledger operation", sequence)
		case *raftcmdpb.LedgerScopedOrder_Apply:
			switch operation := payload.Apply.GetData().(type) {
			case nil:
				return nil, fmt.Errorf("creation audit %d has incomplete order evidence: missing apply operation", sequence)
			case *raftcmdpb.LedgerApplyOrder_CreateIndex:
				id := operation.CreateIndex.GetId()
				if id.GetKind() == nil {
					return nil, fmt.Errorf("creation audit %d has incomplete order evidence: missing index identity", sequence)
				}
				if metadata := id.GetMetadata(); metadata != nil && metadata.GetKey() == "" {
					return nil, fmt.Errorf("creation audit %d has incomplete order evidence: missing metadata index key", sequence)
				}
				if !indexes.Supported(id) {
					return nil, fmt.Errorf("creation audit %d has unsupported index identity", sequence)
				}
			}
		}
	}

	return order, nil
}

// freshCreationLogs checks the complete expected creation shape. A no-log
// success cannot establish ownership, and an empty range with item references
// is contradictory evidence.
func freshCreationLogs(entry *auditpb.AuditEntry) (bool, error) {
	success := entry.GetSuccess()
	lo, hi := success.GetMinLogSequence(), success.GetMaxLogSequence()
	if lo == 0 && hi == 0 {
		for pos, item := range entry.GetItems() {
			if item.GetLogSequence() != 0 {
				return false, fmt.Errorf("creation audit %d has inconsistent no-log evidence at order %d", entry.GetSequence(), pos)
			}
		}

		return false, nil
	}
	if lo == 0 || hi < lo || hi-lo+1 != uint64(entry.GetOrderCount()) {
		return false, fmt.Errorf("creation audit %d has incomplete log range", entry.GetSequence())
	}
	for pos, item := range entry.GetItems() {
		if item.GetLogSequence() != lo+uint64(pos) {
			return false, fmt.Errorf("creation audit %d has incomplete log evidence at order %d", entry.GetSequence(), pos)
		}
	}

	return true, nil
}

func matchesCreationDate(entry *auditpb.AuditEntry, current *commonpb.Index) (bool, error) {
	// Audit and registry creation dates are effective HLC values. The first
	// applied order already advances the clock past zero.
	auditDate := entry.GetTimestamp().GetData()
	if auditDate == 0 {
		return false, fmt.Errorf("creation audit %d has no timestamp", entry.GetSequence())
	}
	if current == nil {
		return false, nil
	}
	createdAt := current.GetCreatedAt().GetData()
	if createdAt == 0 {
		return false, fmt.Errorf("current index has no creation date for audit entry %d", entry.GetSequence())
	}

	return auditDate == createdAt, nil
}
