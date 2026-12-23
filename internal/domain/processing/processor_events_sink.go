package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func readOrderSink(ctx *Context, name string) (commonpb.SinkConfigReader, domain.Describable) {
	sink, journalErr, err := domain.ReadCatalogPresence(ctx.currentReadJournal(), attrcode.SinkConfig, domain.SinkConfigKey{Name: name},
		func() (commonpb.SinkConfigReader, error) { return ctx.Scope.GetSinkConfig(name) })
	if err != nil {
		return nil, domain.StoreFailure("checking existing sink "+name, err)
	}

	return sink, journalErr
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

	existing, err := readOrderSink(ctx, cfg.GetName())
	if err != nil {
		return nil, err
	}

	if existing != nil {
		return nil, &domain.ErrSinkAlreadyExists{Name: cfg.GetName()}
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
	existing, err := readOrderSink(ctx, order.GetName())
	if err != nil {
		return nil, err
	}

	if existing == nil {
		return nil, &domain.ErrSinkNotFound{Name: order.GetName()}
	}
	if order.GetControllerId() != "" && existing.GetControllerId() != order.GetControllerId() {
		return nil, &domain.ErrSinkControllerMismatch{
			Name: order.GetName(), ControllerID: order.GetControllerId(),
		}
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RemovedEventsSink{
			RemovedEventsSink: &commonpb.RemovedEventsSinkLog{
				Name: order.GetName(),
			},
		},
	}, nil
}
