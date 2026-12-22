package query

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

var queryTracer = otel.Tracer("query")

// ReadLedgers returns a cursor over all registered ledgers from the given reader.
func ReadLedgers(ctx context.Context, reader dal.PebbleReader) (cursor.Cursor[*commonpb.LedgerInfo], error) {
	_, span := queryTracer.Start(ctx, "query.list_ledgers")
	defer span.End()

	cursor, err := dal.ScanProtoPrefix[*commonpb.LedgerInfo](reader, dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketLedgerInfo))
	if err != nil {
		return nil, fmt.Errorf("creating iterator for ledger info: %w", err)
	}

	return cursor, nil
}

// readLedgerInfoRow reads one ledger's LedgerInfo row through the given
// getter. A nil info means the row is absent; a soft-deleted ledger still has
// one, with DeletedAt stamped. Callers own the interpretation of both.
func readLedgerInfoRow(reader dal.PebbleGetter, name string) (*commonpb.LedgerInfo, error) {
	kb := dal.NewKeyBuilder()
	kb.PutDefaultBucketZonePrefix(dal.BucketZoneSettings, dal.SubBucketLedgerInfo).PutLedgerName(name)

	return dal.ReadProto[*commonpb.LedgerInfo](reader, kb.Build())
}

// GetLedgerByName retrieves a ledger by its name from the given reader.
// Returns domain.ErrNotFound if the ledger does not exist or is soft-deleted.
func GetLedgerByName(ctx context.Context, reader dal.PebbleGetter, name string) (*commonpb.LedgerInfo, error) {
	_, span := queryTracer.Start(ctx, "query.get_ledger",
		trace.WithAttributes(attribute.String("ledger", name)))
	defer span.End()

	info, err := readLedgerInfoRow(reader, name)
	if err != nil {
		return nil, fmt.Errorf("getting ledger by name: %w", err)
	}

	if info == nil || info.GetDeletedAt() != nil {
		return nil, domain.ErrNotFound
	}

	return info, nil
}

// EnrichLedgerMetadata populates the Metadata field on LedgerInfo by scanning
// the ledger metadata attributes from Pebble. The metadata field on LedgerInfo
// is read-time only (not stored as part of LedgerInfo in the attribute store).
func EnrichLedgerMetadata(reader dal.PebbleReader, attrs *attributes.Attributes, info *commonpb.LedgerInfo) error {
	if info == nil {
		return nil
	}

	// Canonical prefix for this ledger's metadata: [ledgerName padded 64B]\x01
	prefix := make([]byte, dal.LedgerNameFixedSize+1)
	copy(prefix[:dal.LedgerNameFixedSize], info.GetName())
	prefix[dal.LedgerNameFixedSize] = 0x01

	entries, err := attrs.LedgerMetadata.ComputeAllForPrefix(reader, prefix)
	if err != nil {
		return fmt.Errorf("scanning ledger metadata for %q: %w", info.GetName(), err)
	}

	if len(entries) == 0 {
		return nil
	}

	metadata := make(map[string]*commonpb.MetadataValue, len(entries))

	for _, entry := range entries {
		var key domain.LedgerMetadataKey
		if err := key.Unmarshal(entry.CanonicalKey); err != nil {
			return fmt.Errorf("unmarshaling ledger metadata key: %w", err)
		}

		metadata[key.Key] = entry.Value
	}

	// Metadata is returned verbatim. declared_type is an index hint, not an
	// API contract — read paths surface what the client wrote.
	info.Metadata = metadata

	return nil
}

// ReadNextLedgerID reads the next ledger ID counter from Pebble.
// Returns 1 if no counter has been stored yet.
func ReadNextLedgerID(reader dal.PebbleGetter) (uint32, error) {
	v, err := dal.ReadUint32(reader, []byte{dal.ZoneClusterRetained, dal.SubGlobNextLedgerID}, 1)
	if err != nil {
		return 0, fmt.Errorf("getting next ledger ID: %w", err)
	}

	return v, nil
}
