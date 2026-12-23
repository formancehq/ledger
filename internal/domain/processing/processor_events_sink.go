package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// ReadEventsSinkTarget observes the sink and evaluates the registry rule
// shared by prediction and apply. Additions require an empty slot.
func ReadEventsSinkTarget(journal *domain.PreparationReadJournal, key domain.SinkConfigKey, adding bool, controllerID string, load func() (commonpb.SinkConfigReader, error)) (domain.Describable, error) {
	existing, failure, err := domain.ReadCatalogPresence(journal, attrcode.SinkConfig, key, load)
	if err != nil || failure != nil {
		return failure, err
	}
	if adding {
		if existing != nil {
			return &domain.ErrSinkAlreadyExists{Name: key.Name}, nil
		}

		return nil, nil
	}
	if existing == nil {
		return &domain.ErrSinkNotFound{Name: key.Name}, nil
	}
	if controllerID != "" && existing.GetControllerId() != controllerID {
		return &domain.ErrSinkControllerMismatch{Name: key.Name, ControllerID: controllerID}, nil
	}

	return nil, nil
}

func checkEventsSinkTarget(ctx *Context, name string, adding bool, controllerID string) domain.Describable {
	failure, err := ReadEventsSinkTarget(ctx.currentReadJournal(), domain.SinkConfigKey{Name: name}, adding, controllerID,
		func() (commonpb.SinkConfigReader, error) { return ctx.Scope.GetSinkConfig(name) })
	if err != nil {
		return domain.StoreFailure("checking existing sink "+name, err)
	}

	return failure
}

func processAddEventsSink(order *raftcmdpb.AddEventsSinkOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	cfg := order.GetConfig()

	if cfg.GetBatchSize() > domain.MaxSinkBatchSize {
		return nil, &domain.ErrSinkBatchSizeTooLarge{
			Name:      cfg.GetName(),
			BatchSize: cfg.GetBatchSize(),
			Max:       domain.MaxSinkBatchSize,
		}
	}

	if failure := checkEventsSinkTarget(ctx, cfg.GetName(), true, ""); failure != nil {
		return nil, failure
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_AddedEventsSink{
			AddedEventsSink: &commonpb.AddedEventsSinkLog{
				Config: cfg,
			},
		},
	}, nil
}

func processRemoveEventsSink(order *raftcmdpb.RemoveEventsSinkOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	if failure := checkEventsSinkTarget(ctx, order.GetName(), false, order.GetControllerId()); failure != nil {
		return nil, failure
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RemovedEventsSink{
			RemovedEventsSink: &commonpb.RemovedEventsSinkLog{
				Name: order.GetName(),
			},
		},
	}, nil
}
