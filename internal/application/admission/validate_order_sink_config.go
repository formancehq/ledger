package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// validateOrderSinkConfig checks new configurations before consensus, independent
// of optional sink build tags. Existing committed entries are not revalidated.
func validateOrderSinkConfig(order *raftcmdpb.Order) domain.Describable {
	add := order.GetSystemScoped().GetAddEventsSink()
	if add == nil {
		return nil
	}
	if err := add.ValidateInput(); err != nil {
		return err
	}
	cfg := add.GetConfig()
	if err := cfg.ValidateInput(); err != nil {
		return err
	}
	if nats := cfg.GetNats(); nats != nil {
		if err := nats.ValidateInput(); err != nil {
			return err
		}
	}
	if clickhouse := cfg.GetClickhouse(); clickhouse != nil {
		if err := clickhouse.ValidateInput(); err != nil {
			return err
		}
	}

	return nil
}
