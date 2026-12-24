package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// ReadIndexTarget binds the registry slot used by creation and schema
// changes. Admission can project just its presence; apply retains the row.
func ReadIndexTarget[T comparable](journal *domain.PreparationReadJournal, key domain.IndexKey, load func(domain.IndexKey) (T, error)) (T, domain.Describable, error) {
	return domain.ReadCatalogPresence(journal, attrcode.Index, key, func() (T, error) { return load(key) })
}

func readOrderIndex(ctx *Context, ledger string, id *commonpb.IndexID, operation string) (commonpb.IndexReader, domain.Describable) {
	index, journalErr, err := ReadIndexTarget(ctx.currentReadJournal(), indexes.KeyFor(ledger, id),
		func(domain.IndexKey) (commonpb.IndexReader, error) {
			return indexes.Find(ctx.Scope.Indexes(), ledger, id)
		})
	if err != nil {
		return nil, domain.StoreFailure(operation, err)
	}

	return index, journalErr
}

func processCreateBucketIndex(order *raftcmdpb.CreateIndexOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	id := order.GetId()
	if !indexes.SupportsAuditField(id.GetAudit()) {
		return nil, &domain.ErrInvalidOrderType{TypeName: "unsupported bucket index"}
	}
	existing, err := readOrderIndex(ctx, "", id, "loading bucket index")
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, &domain.ErrIndexAlreadyExists{Index: indexes.Canonical(id)}
	}
	indexes.Put(ctx.Scope.Indexes(), "", &commonpb.Index{
		Id: id, CreatedAt: ctx.Scope.GetDate().Mutate(), ForwardEncodingVersion: 1,
	})

	return &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateBucketIndex{
		CreateBucketIndex: &commonpb.CreatedIndexLog{Id: id},
	}}, nil
}

// DropIndex applies a blind tombstone through the supplied store.
func DropIndex(key domain.IndexKey, journal *domain.PreparationReadJournal, remove func(domain.IndexKey) error) domain.Describable {
	if failure := journal.AttributeCall(raftcmdpb.AttributeDelete, attrcode.Index, key); failure != nil {
		return failure
	}
	if err := remove(key); err != nil {
		return domain.StoreFailure("dropping index", err)
	}

	return nil
}

func (ctx *Context) dropIndex(ledger string, id *commonpb.IndexID) domain.Describable {
	journal := ctx.preparation.reads
	if len(journal.RemainingReads()) == 0 {
		journal = nil
	}

	return DropIndex(indexes.KeyFor(ledger, id), journal, ctx.Scope.Indexes().Delete)
}

func processDropBucketIndex(order *raftcmdpb.DropIndexOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	id := order.GetId()
	if !indexes.SupportsAuditField(id.GetAudit()) {
		return nil, &domain.ErrInvalidOrderType{TypeName: "unsupported bucket index"}
	}
	if failure := ctx.dropIndex("", id); failure != nil {
		return nil, failure
	}

	return &commonpb.LogPayload{Type: &commonpb.LogPayload_DropBucketIndex{
		DropBucketIndex: &commonpb.DroppedIndexLog{Id: id},
	}}, nil
}

func processCreateIndex(ledger string, order *raftcmdpb.CreateIndexOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	info, loadErr := loadLedgerReader(ctx.Scope, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	id := order.GetId()
	existing, err := readOrderIndex(ctx, ledger, id, "loading index")
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, &domain.ErrIndexAlreadyExists{Index: indexes.Canonical(id)}
	}

	if err := validateIndexTarget(info, id); err != nil {
		return nil, err
	}

	// The registry is keyed off the command envelope, never the loaded
	// projection's mutable name field, so a divergent LedgerInfo.name cannot
	// redirect the write to another ledger's index keys. The Ledger field
	// below carries the same envelope value, keeping key and payload
	// consistent. The existence check above rejects a fresh duplicate before
	// any registry mutation or CreatedIndexLog is produced.
	boundType, boundTypeDeclared := indexBoundType(info, id)

	indexes.Put(ctx.Scope.Indexes(), ledger, &commonpb.Index{
		Id:           id,
		CreatedAt:    ctx.Scope.GetDate().Mutate(),
		Ledger:       ledger,
		ControllerId: order.GetControllerId(),
		// First version each replica will build into when the initial
		// backfill runs (cf. EN-1323 per-replica versioning).
		ForwardEncodingVersion: 1,
	})

	return buildCreatedIndexLogPayload(id, boundType, boundTypeDeclared, order.GetControllerId()), nil
}

func processDropIndex(ledger string, order *raftcmdpb.DropIndexOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	// The loaded projection is only needed to validate that the ledger exists
	// and is not soft-deleted; the registry key comes from the envelope below.
	if _, loadErr := loadLedgerReader(ctx.Scope, ledger); loadErr != nil {
		return nil, loadErr
	}

	id := order.GetId()
	// Dropping is idempotent by contract (openapi.yml dropIndex): unlike
	// processCreateIndex there is no registry lookup, so an id with no entry
	// still tombstones the key and records a DroppedIndexLog.
	// Key off the command envelope, never the loaded projection's mutable
	// name field (see processCreateIndex).
	if failure := ctx.dropIndex(ledger, id); failure != nil {
		return nil, failure
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_DropIndex{
			DropIndex: &commonpb.DroppedIndexLog{Id: id},
		},
	}, nil
}

// validateIndexTarget enforces invariants on what an IndexID can refer to
// before an Index entry is persisted. Built-in indexes are always valid by
// virtue of the enum; metadata indexes require that the schema field has been
// declared with SetMetadataFieldType first.
func validateIndexTarget(info commonpb.LedgerInfoReader, id *commonpb.IndexID) domain.SerializableError {
	if id == nil {
		return nil
	}

	meta, ok := id.GetKind().(*commonpb.IndexID_Metadata)
	if !ok {
		return nil
	}

	field, _ := schemaFieldForTarget(info, meta.Metadata.GetTarget(), meta.Metadata.GetKey())
	if field == nil {
		return &domain.ErrMetadataFieldNotInSchema{
			Target: meta.Metadata.GetTarget().String(),
			Key:    meta.Metadata.GetKey(),
		}
	}

	return nil
}

// schemaFieldForTarget is the reader-based twin of
// commonpb.SchemaFieldForTarget: it resolves the declared metadata field
// for (targetType, key) from the immutable LedgerInfo reader without
// cloning the schema.
func schemaFieldForTarget(info commonpb.LedgerInfoReader, targetType commonpb.TargetType, key string) (commonpb.MetadataFieldSchemaReader, bool) {
	if info == nil {
		return nil, false
	}

	schema := info.GetMetadataSchema()
	if schema == nil {
		return nil, false
	}

	var field commonpb.MetadataFieldSchemaReader

	switch targetType {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		field, _ = schema.GetAccountFields().Get(key)
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		field, _ = schema.GetTransactionFields().Get(key)
	case commonpb.TargetType_TARGET_TYPE_LEDGER:
		field, _ = schema.GetLedgerFields().Get(key)
	}

	return field, field != nil
}

// indexBoundType resolves the declared type the index's first version binds
// to: the schema entry for the indexed metadata field at this point in the
// order stream. The log carries the binding so replicas folding it at any
// replay distance bind the same type (see CreatedIndexLog.bound_type).
// Builtin indexes have no metadata field and carry no binding.
func indexBoundType(info commonpb.LedgerInfoReader, id *commonpb.IndexID) (commonpb.MetadataType, bool) {
	meta, ok := id.GetKind().(*commonpb.IndexID_Metadata)
	if !ok || meta.Metadata == nil {
		return 0, false
	}

	field, ok := schemaFieldForTarget(info, meta.Metadata.GetTarget(), meta.Metadata.GetKey())
	if !ok {
		return 0, false
	}

	return field.GetType(), true
}

func buildCreatedIndexLogPayload(id *commonpb.IndexID, boundType commonpb.MetadataType, boundTypeDeclared bool, controllerID string) *commonpb.LedgerLogPayload {
	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreateIndex{
			CreateIndex: &commonpb.CreatedIndexLog{
				Id:                id,
				BoundType:         boundType,
				BoundTypeDeclared: boundTypeDeclared,
				ControllerId:      controllerID,
			},
		},
	}
}
