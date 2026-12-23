package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// catalogPreparation projects presence only. Query updates and schema
// changes can alter a row without changing its presence. Apply still reads
// the full row for validation, mutation and audit.
type catalogPreparation struct {
	indexes map[domain.IndexKey]bool
	queries map[domain.PreparedQueryKey]*commonpb.PreparedQuery
	sinks   map[domain.SinkConfigKey]*commonpb.SinkConfig
}

func (c *catalogPreparation) prepare(view *preparationView, order *raftcmdpb.Order, budget *domain.PreparationReadBudget) error {
	attrs := view.admission.attrs
	if system := order.GetSystemScoped(); system != nil {
		switch op := system.GetPayload().(type) {
		case *raftcmdpb.SystemScopedOrder_CreateBucketIndex:
			key := indexes.KeyFor("", op.CreateBucketIndex.GetId())

			return observeCatalogOrder(view, order, budget, attrs.Index.Get, dal.SubAttrIndex, key, &c.indexes, catalogPresent)
		case *raftcmdpb.SystemScopedOrder_DropBucketIndex:
			recordCatalogPresence(&c.indexes, indexes.KeyFor("", op.DropBucketIndex.GetId()), false)
		case *raftcmdpb.SystemScopedOrder_AddEventsSink:
			key := domain.SinkConfigKey{Name: op.AddEventsSink.GetConfig().GetName()}

			return c.prepareSink(view, order, budget, key, op.AddEventsSink.GetConfig(), true, "")
		case *raftcmdpb.SystemScopedOrder_RemoveEventsSink:
			key := domain.SinkConfigKey{Name: op.RemoveEventsSink.GetName()}

			return c.prepareSink(view, order, budget, key, nil, false, op.RemoveEventsSink.GetControllerId())
		}

		return nil
	}

	ledger := order.GetLedgerScoped()
	name := ledger.GetLedger()
	switch op := ledger.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_CreatePreparedQuery:
		key := domain.PreparedQueryKey{LedgerName: name, Name: op.CreatePreparedQuery.GetQuery().GetName()}

		return c.prepareQuery(view, order, budget, key, op.CreatePreparedQuery.GetQuery(), nil, true)
	case *raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery:
		key := domain.PreparedQueryKey{LedgerName: name, Name: op.UpdatePreparedQuery.GetName()}

		return c.prepareQuery(view, order, budget, key, nil, op.UpdatePreparedQuery, false)
	case *raftcmdpb.LedgerScopedOrder_DeletePreparedQuery:
		key := domain.PreparedQueryKey{LedgerName: name, Name: op.DeletePreparedQuery.GetName()}

		return c.prepareQuery(view, order, budget, key, nil, nil, false)
	case *raftcmdpb.LedgerScopedOrder_Apply:
		switch apply := op.Apply.GetData().(type) {
		case *raftcmdpb.LedgerApplyOrder_CreateIndex:
			key := indexes.KeyFor(name, apply.CreateIndex.GetId())

			return observeCatalogOrder(view, order, budget, attrs.Index.Get, dal.SubAttrIndex, key, &c.indexes, catalogPresent)
		case *raftcmdpb.LedgerApplyOrder_DropIndex:
			recordCatalogPresence(&c.indexes, indexes.KeyFor(name, apply.DropIndex.GetId()), false)
		case *raftcmdpb.LedgerApplyOrder_SetMetadataFieldType:
			key := indexes.KeyFor(name, indexes.MetadataID(apply.SetMetadataFieldType.GetTargetType(), apply.SetMetadataFieldType.GetKey()))

			return observeCatalogOrder(view, order, budget, attrs.Index.Get, dal.SubAttrIndex, key, &c.indexes, catalogUnchanged)
		case *raftcmdpb.LedgerApplyOrder_RemoveMetadataFieldType:
			key := indexes.KeyFor(name, indexes.MetadataID(apply.RemoveMetadataFieldType.GetTargetType(), apply.RemoveMetadataFieldType.GetKey()))

			return observeCatalogOrder(view, order, budget, attrs.Index.Get, dal.SubAttrIndex, key, &c.indexes, catalogAbsent)
		}
	}

	return nil
}

type catalogEffect uint8

const (
	catalogUnchanged catalogEffect = iota
	catalogPresent
	catalogAbsent
)

type catalogKey interface {
	domain.AttributeKey
	comparable
	Bytes() []byte
}

func recordCatalogPresence[K comparable](overlay *map[K]bool, key K, present bool) {
	if *overlay == nil {
		*overlay = make(map[K]bool)
	}
	(*overlay)[key] = present
}

func observeCatalogOrder[K catalogKey, V comparable](
	view *preparationView, order *raftcmdpb.Order, budget *domain.PreparationReadBudget,
	load func(dal.PebbleGetter, []byte) (V, error), code byte, key K, overlay *map[K]bool, effect catalogEffect,
) error {
	journal := budget.NewJournal()
	_, failure, err := domain.ReadCatalogPresence(&journal, code, key, func() (bool, error) {
		if present, ok := (*overlay)[key]; ok {
			return present, nil
		}

		snapshot, err := view.snapshot()
		if err != nil {
			return false, err
		}
		value, err := load(snapshot, key.Bytes())
		var zero V

		return value != zero, err
	})
	if err != nil {
		return preparationReadFailure(err)
	}
	if failure != nil {
		return failure
	}

	recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)
	if effect != catalogUnchanged {
		recordCatalogPresence(overlay, key, effect == catalogPresent)
	}

	return nil
}

func (c *catalogPreparation) prepareSink(view *preparationView, order *raftcmdpb.Order, budget *domain.PreparationReadBudget, key domain.SinkConfigKey, next *commonpb.SinkConfig, adding bool, controllerID string) error {
	journal := budget.NewJournal()
	failure, err := processing.ReadEventsSinkTarget(&journal, key, adding, controllerID, func() (commonpb.SinkConfigReader, error) {
		if sink, ok := c.sinks[key]; ok {
			return sink.AsReader(), nil
		}
		snapshot, err := view.snapshot()
		if err != nil {
			return nil, err
		}
		sink, err := view.admission.attrs.SinkConfig.Get(snapshot, key.Bytes())

		return sink.AsReader(), err
	})
	if err != nil {
		return preparationReadFailure(err)
	}
	if err := recordCatalogDecision(order, &journal, failure); err != nil || failure != nil {
		return err
	}
	if c.sinks == nil {
		c.sinks = make(map[domain.SinkConfigKey]*commonpb.SinkConfig)
	}
	c.sinks[key] = next

	return nil
}

func (c *catalogPreparation) prepareQuery(view *preparationView, order *raftcmdpb.Order, budget *domain.PreparationReadBudget, key domain.PreparedQueryKey, next *commonpb.PreparedQuery, update *raftcmdpb.UpdatePreparedQueryOrder, creating bool) error {
	journal := budget.NewJournal()
	current, failure, err := processing.ReadPreparedQueryTarget(&journal, key, creating, func() (commonpb.PreparedQueryReader, error) {
		if query, ok := c.queries[key]; ok {
			return query.AsReader(), nil
		}
		snapshot, err := view.snapshot()
		if err != nil {
			return nil, err
		}
		query, err := view.admission.attrs.PreparedQuery.Get(snapshot, key.Bytes())

		return query.AsReader(), err
	})
	if err != nil {
		return preparationReadFailure(err)
	}
	if err := recordCatalogDecision(order, &journal, failure); err != nil || failure != nil {
		return err
	}
	if update != nil {
		next, _, failure = processing.UpdatedPreparedQuery(current, update)
		if failure != nil {
			// Apply decides whether this update is valid after its prerequisites.
			return nil
		}
	}
	if c.queries == nil {
		c.queries = make(map[domain.PreparedQueryKey]*commonpb.PreparedQuery)
	}
	c.queries[key] = next

	return nil
}

// An observed business refusal contributes no effects to later preparation.
// It still reaches apply, where idempotency and current state decide it.
func recordCatalogDecision(order *raftcmdpb.Order, journal *domain.PreparationReadJournal, failure domain.Describable) error {
	if _, exceeded := failure.(*domain.ErrExecutionPlanTooLarge); exceeded {
		return failure
	}
	recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)

	return nil
}
