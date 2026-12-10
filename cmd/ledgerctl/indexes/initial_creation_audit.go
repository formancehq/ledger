package indexes

import (
	"fmt"
	"strings"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// attributedInitialIndexes verifies the entire atomic ledger creation before
// attributing any current row. A prefix alone, partial body or stale status
// cannot establish ownership. Dates distinguish later external replacements.
func attributedInitialIndexes(entry *auditpb.AuditEntry, ledger, prefix string, current map[string]*commonpb.Index) (map[string]bool, error) {
	owned := make(map[string]bool)
	if prefix == "" || !strings.HasPrefix(entry.GetIdempotency().GetKey(), prefix) || entry.GetSuccess() == nil {
		return owned, nil
	}
	orders, err := readCreationOrders(entry)
	if err != nil {
		return nil, err
	}
	if len(orders) < 2 {
		return owned, nil
	}
	created := make(map[string]bool)
	for position, order := range orders {
		scoped := order.GetLedgerScoped()
		if scoped.GetLedger() != ledger {
			return owned, nil
		}
		if position == 0 {
			if scoped.GetCreateLedger() == nil {
				return owned, nil
			}

			continue
		}
		create := scoped.GetApply().GetCreateIndex()
		if create == nil {
			return owned, nil
		}
		canonical := indexes.Canonical(create.GetId())
		if created[canonical] {
			return nil, fmt.Errorf("creation audit %d repeats index %s", entry.GetSequence(), canonical)
		}
		created[canonical] = true
	}
	fresh, err := freshCreationLogs(entry)
	if err != nil {
		return nil, err
	}
	if !fresh {
		return owned, nil
	}
	for canonical := range created {
		matches, err := matchesCreationDate(entry, current[canonical])
		if err != nil {
			return nil, err
		}
		if matches {
			owned[canonical] = true
		}
	}

	return owned, nil
}
