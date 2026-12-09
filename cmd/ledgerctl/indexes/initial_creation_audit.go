package indexes

import (
	"fmt"
	"strings"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// attributedInitialIndexes proves ownership from the complete, successful
// ledger-create proposal. A current registry row must still bear its timestamp.
func attributedInitialIndexes(entry *auditpb.AuditEntry, ledger, prefix string, current map[string]*commonpb.Index) (map[string]bool, error) {
	owned := make(map[string]bool)
	success := entry.GetSuccess()
	if prefix == "" || !strings.HasPrefix(entry.GetIdempotency().GetKey(), prefix) || success == nil || entry.GetOrderCount() < 2 {
		return owned, nil
	}
	items := entry.GetItems()
	if len(items) != int(entry.GetOrderCount()) {
		return nil, fmt.Errorf("incomplete initial creation audit %d", entry.GetSequence())
	}
	firstSequence, lastSequence := success.GetMinLogSequence(), success.GetMaxLogSequence()
	if firstSequence == 0 || lastSequence < firstSequence || lastSequence-firstSequence+1 != uint64(len(items)) || entry.GetTimestamp() == nil {
		return owned, nil
	}
	batch := make(map[string]bool)
	for i, item := range items {
		if item.GetOrderIndex() != uint32(i) || item.GetLogSequence() != firstSequence+uint64(i) {
			return owned, nil
		}
		order := &raftcmdpb.Order{}
		if err := order.UnmarshalVT(item.GetSerializedOrder()); err != nil {
			return nil, fmt.Errorf("decoding initial creation audit %d: %w", entry.GetSequence(), err)
		}
		scoped := order.GetLedgerScoped()
		if scoped == nil || scoped.GetLedger() != ledger {
			return owned, nil
		}
		if i == 0 {
			if scoped.GetCreateLedger() == nil {
				return owned, nil
			}

			continue
		}
		create := scoped.GetApply().GetCreateIndex()
		if create == nil || !indexes.Supported(create.GetId()) {
			return owned, nil
		}
		canonical := indexes.Canonical(create.GetId())
		if batch[canonical] {
			return owned, nil
		}
		batch[canonical] = true
	}
	for canonical := range batch {
		idx := current[canonical]
		if idx != nil && idx.GetCreatedAt() != nil && idx.GetCreatedAt().GetData() == entry.GetTimestamp().GetData() {
			owned[canonical] = true
		}
	}

	return owned, nil
}
