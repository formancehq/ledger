package query

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/cockroachdb/pebble/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
)

var queryTracer = otel.Tracer("query")

// ReadLedgers returns a cursor over all registered ledgers, including tombstones.
// The reader must be pinned when it contains fragmented policies.
func ReadLedgers(ctx context.Context, reader dal.PebbleReader) (cursor.Cursor[*commonpb.LedgerInfo], error) {
	_, span := queryTracer.Start(ctx, "query.list_ledgers")
	defer span.End()

	iter, err := dal.NewBoundedIter(reader, []byte{dal.ZoneGlobal, dal.SubGlobLedgerInfo},
		dal.ZonePrefixUpperBound(dal.ZoneGlobal, dal.SubGlobLedgerInfo))
	if err != nil {
		return nil, fmt.Errorf("creating iterator for ledger info: %w", err)
	}

	return &ledgerInfoRows{ctx: ctx, iter: iter, reader: reader}, nil
}

type ledgerInfoRows struct {
	ctx     context.Context
	iter    *pebble.Iterator
	reader  dal.PebbleReader
	started bool
}

func (c *ledgerInfoRows) Next() (*commonpb.LedgerInfo, error) {
	var valid bool
	if c.started {
		valid = c.iter.Next()
	} else {
		c.started = true
		valid = c.iter.First()
	}
	if !valid {
		if err := c.iter.Error(); err != nil {
			return nil, err
		}

		return nil, io.EOF
	}
	value, err := c.iter.ValueAndErr()
	if err != nil {
		return nil, fmt.Errorf("reading ledger info: %w", err)
	}
	info, record, err := decodeLedgerInfo(c.reader, value)
	if err != nil || record == nil {
		return info, err
	}
	// Fragment ownership follows the physical key even if the embedded
	// LedgerInfo name differs. Legacy rows still use their original decoder.
	name, err := policyrecord.OwnerName(policyrecord.Global, c.iter.Key())
	if err != nil {
		return nil, fmt.Errorf("reading split ledger policy: %w", err)
	}

	return record.Materialize(c.ctx, c.reader, policyrecord.Global, name)
}

func (c *ledgerInfoRows) Close() error { return c.iter.Close() }

func decodeLedgerInfo(reader dal.PebbleGetter, raw []byte) (*commonpb.LedgerInfo, *policyrecord.Record, error) {
	record, split, err := policyrecord.Decode(raw)
	if err != nil {
		return nil, nil, err
	}
	if !split {
		info := new(commonpb.LedgerInfo)
		if err := info.UnmarshalVT(raw); err != nil {
			return nil, nil, err
		}

		return info, nil, nil
	}
	enabled, err := FragmentedStorageEnabled(reader)
	if err != nil {
		return nil, nil, err
	}
	if !enabled {
		return nil, nil, errors.New("split ledger policy is not supported by the published storage layout")
	}

	return record.Shell(), record, nil
}

// readLedgerInfoShell reads only the owner row. It is safe to use when a
// caller needs a fresh liveness read from a live getter.
func readLedgerInfoShell(reader dal.PebbleGetter, name string) (*commonpb.LedgerInfo, error) {
	info, _, err := readLedgerInfoRecord(reader, ledgerInfoKey(name))

	return info, err
}

func ledgerInfoKey(name string) []byte {
	return dal.NewKeyBuilder().PutZonePrefix(dal.ZoneGlobal, dal.SubGlobLedgerInfo).PutLedgerName(name).Build()
}

func readLedgerInfoRecord(reader dal.PebbleGetter, key []byte) (info *commonpb.LedgerInfo, record *policyrecord.Record, retErr error) {
	raw, closer, err := reader.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer func() { retErr = errors.Join(retErr, closer.Close()) }()

	return decodeLedgerInfo(reader, raw)
}

// GetLedgerByName retrieves a ledger by its name from a pinned reader.
// Returns domain.ErrNotFound if the ledger does not exist or is soft-deleted.
func GetLedgerByName(ctx context.Context, reader dal.PebbleReader, name string) (*commonpb.LedgerInfo, error) {
	_, span := queryTracer.Start(ctx, "query.get_ledger",
		trace.WithAttributes(attribute.String("ledger", name)))
	defer span.End()

	info, record, err := readLedgerInfoRecord(reader, ledgerInfoKey(name))
	if err != nil {
		return nil, fmt.Errorf("getting ledger by name: %w", err)
	}

	if info == nil || info.GetDeletedAt() != nil {
		return nil, domain.ErrNotFound
	}
	if record != nil {
		info, err = record.Materialize(ctx, reader, policyrecord.Global, name)
		if err != nil {
			return nil, fmt.Errorf("reading ledger policy for %q: %w", name, err)
		}
	}

	return info, nil
}

// GetLedgerByNameFromStore pins a coherent view for a standalone lookup.
func GetLedgerByNameFromStore(ctx context.Context, store *dal.Store, name string) (_ *commonpb.LedgerInfo, retErr error) {
	reader, err := store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("pinning ledger lookup: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, reader.Close()) }()

	return GetLedgerByName(ctx, reader, name)
}

// ReadCanonicalLedgerInfo loads the canonical attribute for admission's
// cache-miss preload from a pinned reader. It preserves tombstones for Raft apply.
func ReadCanonicalLedgerInfo(ctx context.Context, reader dal.PebbleReader, canonical []byte) (*commonpb.LedgerInfo, error) {
	key := append([]byte{dal.ZoneAttributes, dal.SubAttrLedger}, canonical...)
	info, record, err := readLedgerInfoRecord(reader, key)
	if err != nil || record == nil {
		return info, err
	}

	return record.Materialize(ctx, reader, policyrecord.Canonical, string(canonical))
}

// ReadCanonicalLedgerInfoFromStore pins a coherent view for one cache miss.
func ReadCanonicalLedgerInfoFromStore(ctx context.Context, store *dal.Store, canonical []byte) (_ *commonpb.LedgerInfo, retErr error) {
	reader, err := store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("pinning canonical ledger policy: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, reader.Close()) }()

	return ReadCanonicalLedgerInfo(ctx, reader, canonical)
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
	v, err := dal.ReadUint32(reader, []byte{dal.ZoneGlobal, dal.SubGlobNextLedgerID}, 1)
	if err != nil {
		return 0, fmt.Errorf("getting next ledger ID: %w", err)
	}

	return v, nil
}
