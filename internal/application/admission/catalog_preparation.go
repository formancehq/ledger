package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// catalogPreparation projects presence only. Query updates and schema
// changes can alter a row without changing its presence. Apply still reads
// the full row for validation, mutation and audit.
type catalogPreparation struct {
	indexes map[domain.IndexKey]bool
	queries map[domain.PreparedQueryKey]bool
	sinks   map[domain.SinkConfigKey]bool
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

			return observeCatalogOrder(view, order, budget, attrs.SinkConfig.Get, dal.SubAttrSinkConfig, key, &c.sinks, catalogPresent)
		case *raftcmdpb.SystemScopedOrder_RemoveEventsSink:
			key := domain.SinkConfigKey{Name: op.RemoveEventsSink.GetName()}

			return observeCatalogOrder(view, order, budget, attrs.SinkConfig.Get, dal.SubAttrSinkConfig, key, &c.sinks, catalogAbsent)
		}

		return nil
	}

	ledger := order.GetLedgerScoped()
	name := ledger.GetLedger()
	switch op := ledger.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_CreatePreparedQuery:
		key := domain.PreparedQueryKey{LedgerName: name, Name: op.CreatePreparedQuery.GetQuery().GetName()}

		return observeCatalogOrder(view, order, budget, attrs.PreparedQuery.Get, dal.SubAttrPreparedQuery, key, &c.queries, catalogPresent)
	case *raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery:
		key := domain.PreparedQueryKey{LedgerName: name, Name: op.UpdatePreparedQuery.GetName()}

		return observeCatalogOrder(view, order, budget, attrs.PreparedQuery.Get, dal.SubAttrPreparedQuery, key, &c.queries, catalogPresent)
	case *raftcmdpb.LedgerScopedOrder_DeletePreparedQuery:
		key := domain.PreparedQueryKey{LedgerName: name, Name: op.DeletePreparedQuery.GetName()}

		return observeCatalogOrder(view, order, budget, attrs.PreparedQuery.Get, dal.SubAttrPreparedQuery, key, &c.queries, catalogAbsent)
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

	orderTechnical(order).PreparationReadJournal = &raftcmdpb.PreparationReadJournal{Reads: journal.Reads()}
	if effect != catalogUnchanged {
		recordCatalogPresence(overlay, key, effect == catalogPresent)
	}

	return nil
}
