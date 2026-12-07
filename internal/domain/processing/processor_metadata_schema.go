package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// processSetMetadataFieldType updates the declared type of a metadata field.
//
// Stored values are immutable: reads return the verbatim client bytes
// regardless of declared_type. The declared type is an index hint — it
// governs how the indexer encodes forward-index entries. Declaring a type
// is therefore O(1) and never blocks on a background converter; type
// changes can be issued back-to-back without waiting.
//
// If an index covers this field, its forward_encoding_version is bumped so
// the indexer schedules a rewrite to re-encode forward entries under the
// new declared_type.
func processSetMetadataFieldType(ledger string, order *raftcmdpb.SetMetadataFieldTypeOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	s := ctx.Scope

	info, loadErr := loadLedgerReader(s, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	if err := validateMetadataKeyAtApply(order.GetKey(), ctx); err != nil {
		return nil, err
	}

	if ctx.metadataSchema == nil {
		mutable := info.Mutate()
		if mutable.GetMetadataSchema() == nil {
			mutable.MetadataSchema = &commonpb.MetadataSchema{}
		}
		putSchemaField(mutable.GetMetadataSchema(), order.GetTargetType(), order.GetKey(), order.GetType())
		s.Ledgers().Put(domain.LedgerKey{Name: ledger}, mutable)
	}

	// If an index covers this field, bump its forward_encoding_version. The
	// version bump is what triggers each replica to rewrite locally into the
	// new versioned keyspace.
	//
	// The Index entry lives in the bucket-scoped registry (not in
	// LedgerInfo), so we Mutate() a copy and Put it back rather than mutating
	// the cached pointer in place — the Find returns the cache's pointer.
	//
	// The cascade keys off the command envelope, never the loaded projection's
	// mutable name field — the LedgerInfo above is already Put under
	// domain.LedgerKey{Name: ledger}, so keying the index registry off
	// info.GetName() would let a divergent name split the two apart.
	id := indexes.MetadataID(order.GetTargetType(), order.GetKey())
	existing, findErr := indexes.Find(s.Indexes(), ledger, id)
	if findErr != nil {
		return nil, domain.StoreFailure("looking up index for schema change", findErr)
	}

	if existing != nil {
		updated := existing.Mutate()
		updated.ForwardEncodingVersion++
		indexes.Put(s.Indexes(), ledger, updated)
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_SetMetadataFieldType{
			SetMetadataFieldType: &commonpb.SetMetadataFieldTypeLog{
				TargetType: order.GetTargetType(),
				Key:        order.GetKey(),
				Type:       order.GetType(),
			},
		},
	}, nil
}

// processRemoveMetadataFieldType drops the declared type for a metadata field.
// O(1) on the apply path: the field is removed from the schema and any index
// attached to it is dropped. Existing stored values are untouched (they remain
// in their original type; reads no longer coerce them).
func processRemoveMetadataFieldType(ledger string, order *raftcmdpb.RemoveMetadataFieldTypeOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	s := ctx.Scope

	info, loadErr := loadLedgerReader(s, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	if err := validateMetadataKeyAtApply(order.GetKey(), ctx); err != nil {
		return nil, err
	}

	if ctx.metadataSchema == nil {
		mutable := info.Mutate()
		if mutable.GetMetadataSchema() == nil {
			mutable.MetadataSchema = &commonpb.MetadataSchema{}
		}
		switch order.GetTargetType() {
		case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
			delete(mutable.GetMetadataSchema().GetAccountFields(), order.GetKey())
		case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
			delete(mutable.GetMetadataSchema().GetTransactionFields(), order.GetKey())
		case commonpb.TargetType_TARGET_TYPE_LEDGER:
			delete(mutable.GetMetadataSchema().GetLedgerFields(), order.GetKey())
		}
		s.Ledgers().Put(domain.LedgerKey{Name: ledger}, mutable)
	}

	// Cascade: removing a schema field drops any index attached to it. The
	// dropped IndexID is carried in the log so the indexbuilder can purge
	// read-store entries within the same handler pass. We probe the registry
	// for an entry before deleting so the log only carries DroppedIndex when
	// an index actually existed.
	var droppedIndex *commonpb.IndexID

	// Keyed off the command envelope, never the loaded projection's mutable
	// name field (see processSetMetadataFieldType).
	id := indexes.MetadataID(order.GetTargetType(), order.GetKey())
	existing, findErr := indexes.Find(s.Indexes(), ledger, id)
	if findErr != nil {
		return nil, domain.StoreFailure("looking up index for schema removal", findErr)
	}

	if existing != nil {
		if err := indexes.Remove(s.Indexes(), ledger, id); err != nil {
			return nil, domain.StoreFailure("removing metadata field index", err)
		}
		droppedIndex = id
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RemovedMetadataFieldType{
			RemovedMetadataFieldType: &commonpb.RemovedMetadataFieldTypeLog{
				TargetType:   order.GetTargetType(),
				Key:          order.GetKey(),
				DroppedIndex: droppedIndex,
			},
		},
	}, nil
}

// populateInitialSchema builds a MetadataSchema from initial_schema commands
// at ledger creation time. No conversion lifecycle is needed: a brand-new
// ledger has no stored values to convert.
func populateInitialSchema(commands []*commonpb.SetMetadataFieldTypeCommand) *commonpb.MetadataSchema {
	if len(commands) == 0 {
		return nil
	}

	schema := &commonpb.MetadataSchema{}

	for _, cmd := range commands {
		putSchemaField(schema, cmd.GetTargetType(), cmd.GetKey(), cmd.GetType())
	}

	return schema
}

func putSchemaField(schema *commonpb.MetadataSchema, target commonpb.TargetType, key string, declared commonpb.MetadataType) {
	field := &commonpb.MetadataFieldSchema{Type: declared}
	switch target {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		if schema.AccountFields == nil {
			schema.AccountFields = make(map[string]*commonpb.MetadataFieldSchema)
		}
		schema.AccountFields[key] = field
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		if schema.TransactionFields == nil {
			schema.TransactionFields = make(map[string]*commonpb.MetadataFieldSchema)
		}
		schema.TransactionFields[key] = field
	case commonpb.TargetType_TARGET_TYPE_LEDGER:
		if schema.LedgerFields == nil {
			schema.LedgerFields = make(map[string]*commonpb.MetadataFieldSchema)
		}
		schema.LedgerFields[key] = field
	}
}
