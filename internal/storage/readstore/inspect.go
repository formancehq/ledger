package readstore

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// InspectMode controls what the scan produces.
type InspectMode int

const (
	InspectDistinctValuesMode InspectMode = iota
	InspectFacetsMode
	InspectSummaryMode
)

const defaultPageSize = 100

// MaxInspectPageSize bounds the values or facets one inspection page returns,
// whatever the caller asks. It matches the published HTTP pageSize maximum;
// a larger request answers this many values and a cursor to the next page.
const MaxInspectPageSize uint32 = 10000

// InspectParams holds all parameters for an index inspection scan.
type InspectParams struct {
	Reader      dal.PebbleReader
	KB          *dal.KeyBuilder
	LedgerName  string
	Namespace   string // "a:" or "t:"
	MetadataKey string
	// Version is the per-replica forward-encoding version resolved at the
	// caller's horizon. 0 is an invariant — callers must resolve a non-zero
	// version before calling Inspect (or short-circuit and return "index not
	// built locally").
	Version uint32
	// HorizonSequence resolves append-only membership events at the fixed main
	// snapshot's native sequence. Zero preserves the unpinned head view for
	// callers that have no cross-store horizon.
	HorizonSequence uint64
	Mode            InspectMode
	PageSize        uint32
	// CursorBytes is the encoded value to resume past, exclusive (nil = start).
	CursorBytes []byte
	// Backward scans values in descending order, from before CursorBytes (or
	// from the last value when nil).
	Backward bool
}

// InspectResult holds the scan results.
type InspectResult struct {
	Values           []*commonpb.MetadataValue
	Facets           []InspectFacetEntry
	Cardinality      uint64
	Min              *commonpb.MetadataValue
	Max              *commonpb.MetadataValue
	EntitiesWithKey  uint64
	EntitiesWithNull uint64
	// HasMore reports a further value beyond the page in scan order.
	HasMore bool
	// FirstValue and LastValue are the encodings of the page's first and last
	// values in scan order, nil when the page is empty.
	FirstValue []byte
	LastValue  []byte
}

// markValue records value as the page's latest in scan order.
func (r *InspectResult) markValue(value []byte) {
	if r.FirstValue == nil {
		r.FirstValue = value
	}

	r.LastValue = value
}

// InspectFacetEntry is a (value, count) pair.
type InspectFacetEntry struct {
	Value *commonpb.MetadataValue
	Count uint64
}

// forEachLiveGroup walks event keys in [lower, upper) and invokes fn for
// every group (the bytes between prefixLen and the entity terminator) whose
// latest event at or before horizon is an ADD. With horizon zero this means
// the projection head. fn returns false to stop early; its argument is only
// valid for the duration of the call.
//
// A key it cannot read is an error, not a skipped row: statistics derived from
// the events around it would be plausible and wrong, hiding the corruption
// they were computed over.
func forEachLiveGroup(reader dal.PebbleReader, lower, upper []byte, prefixLen int, horizon uint64, fn func(group []byte) bool) error {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return err
	}

	defer func() { _ = iter.Close() }()

	suffix := metadataEventSuffixLen + 1

	var (
		group   []byte
		started bool
		live    bool
	)

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()

		tpos := len(key) - suffix
		if tpos < prefixLen || key[tpos] != metadataEventTerminator {
			return fmt.Errorf("malformed metadata event key %x", key)
		}

		g := key[prefixLen:tpos]
		if !started || !bytes.Equal(g, group) {
			if started && live && !fn(group) {
				return iter.Error()
			}

			group = append(group[:0], g...)
			started = true
			live = false
		}

		if !validEventOp(key[tpos+9]) {
			return fmt.Errorf("malformed metadata event key %x", key)
		}
		if horizon > 0 && binary.BigEndian.Uint64(key[tpos+1:tpos+9]) > horizon {
			continue
		}

		// Events are seq-ascending within a group: the last op wins.
		live = key[tpos+9] == MetadataEventAdd
	}

	if started && live {
		_ = fn(group)
	}

	return iter.Error()
}

// forEachLiveGroupReverse is forEachLiveGroup walking groups in descending
// key order. Within a group events are met seq-descending, so the first one
// at or before horizon decides liveness.
func forEachLiveGroupReverse(reader dal.PebbleReader, lower, upper []byte, prefixLen int, horizon uint64, fn func(group []byte) bool) error {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return err
	}

	defer func() { _ = iter.Close() }()

	suffix := metadataEventSuffixLen + 1

	var (
		group   []byte
		started bool
		decided bool
		live    bool
	)

	for iter.Last(); iter.Valid(); iter.Prev() {
		key := iter.Key()

		tpos := len(key) - suffix
		if tpos < prefixLen || key[tpos] != metadataEventTerminator {
			return fmt.Errorf("malformed metadata event key %x", key)
		}

		g := key[prefixLen:tpos]
		if !started || !bytes.Equal(g, group) {
			if started && live && !fn(group) {
				return iter.Error()
			}

			group = append(group[:0], g...)
			started = true
			decided = false
			live = false
		}

		if !validEventOp(key[tpos+9]) {
			return fmt.Errorf("malformed metadata event key %x", key)
		}
		if decided || horizon > 0 && binary.BigEndian.Uint64(key[tpos+1:tpos+9]) > horizon {
			continue
		}

		live = key[tpos+9] == MetadataEventAdd
		decided = true
	}

	if started && live {
		_ = fn(group)
	}

	return iter.Error()
}

// liveGroupWalker is the signature shared by forEachLiveGroup and
// forEachLiveGroupReverse.
type liveGroupWalker func(reader dal.PebbleReader, lower, upper []byte, prefixLen int, horizon uint64, fn func(group []byte) bool) error

// pageScan returns the bounds and walker of a paginated value scan: past
// CursorBytes in the requested direction, over the whole index otherwise.
func pageScan(params InspectParams, prefix []byte) (lower, upper []byte, walk liveGroupWalker) {
	lower, upper = prefix, IncrementBytes(prefix)

	var resume []byte
	if len(params.CursorBytes) > 0 {
		resume = make([]byte, len(prefix)+len(params.CursorBytes))
		copy(resume, prefix)
		copy(resume[len(prefix):], params.CursorBytes)
	}

	if params.Backward {
		if resume != nil {
			upper = resume
		}

		return lower, upper, forEachLiveGroupReverse
	}

	if resume != nil {
		lower = IncrementBytes(resume)
	}

	return lower, upper, forEachLiveGroup
}

// countLiveGroups counts members whose latest event at or before horizon is an add.
func countLiveGroups(reader dal.PebbleReader, prefix []byte, horizon uint64) (uint64, error) {
	var n uint64

	err := forEachLiveGroup(reader, prefix, IncrementBytes(prefix), len(prefix), horizon, func([]byte) bool {
		n++

		return true
	})

	return n, err
}

// InspectIndex scans a metadata index and returns statistics or values.
func InspectIndex(params InspectParams) (*InspectResult, error) {
	switch params.Mode {
	case InspectDistinctValuesMode:
		return inspectDistinctValues(params)
	case InspectFacetsMode:
		return inspectFacets(params)
	case InspectSummaryMode:
		return inspectSummary(params)
	default:
		return nil, fmt.Errorf("unknown inspect mode: %d", params.Mode)
	}
}

// inspectPageSize applies the default to an unset page size and caps it at
// MaxInspectPageSize, so HTTP and gRPC callers share one bound.
func inspectPageSize(requested uint32) int {
	if requested == 0 {
		return defaultPageSize
	}

	return int(min(requested, MaxInspectPageSize)) // #nosec G115 -- The page size is capped at 10,000.
}

// inspectDistinctValues scans the metadata index and collects unique values with pagination.
func inspectDistinctValues(params InspectParams) (*InspectResult, error) {
	prefix := MetadataIndexPrefixV(params.KB, params.LedgerName, params.Namespace, params.MetadataKey, params.Version)
	lower, upper, walk := pageScan(params, prefix)

	pageSize := inspectPageSize(params.PageSize)

	result := &InspectResult{}

	var (
		prevValueBytes []byte
		decodeErr      error
	)

	err := walk(params.Reader, lower, upper, len(prefix), params.HorizonSequence, func(group []byte) bool {
		_, consumed, decErr := DecodeValue(group)
		if decErr != nil {
			decodeErr = fmt.Errorf("malformed metadata event group %x: %w", group, decErr)

			return false
		}

		currentValueBytes := group[:consumed]
		if bytes.Equal(currentValueBytes, prevValueBytes) {
			return true
		}

		if len(result.Values) >= pageSize {
			result.HasMore = true

			return false
		}

		decoded, _, _ := DecodeValue(group)
		result.Values = append(result.Values, decoded)
		prevValueBytes = make([]byte, len(currentValueBytes))
		copy(prevValueBytes, currentValueBytes)
		result.markValue(prevValueBytes)

		return true
	})
	if err != nil {
		return nil, fmt.Errorf("scanning metadata index events: %w", err)
	}

	if decodeErr != nil {
		return nil, decodeErr
	}

	return result, nil
}

// inspectFacets scans the metadata index and collects (value, count) pairs with pagination.
func inspectFacets(params InspectParams) (*InspectResult, error) {
	prefix := MetadataIndexPrefixV(params.KB, params.LedgerName, params.Namespace, params.MetadataKey, params.Version)
	lower, upper, walk := pageScan(params, prefix)

	pageSize := inspectPageSize(params.PageSize)

	result := &InspectResult{}

	var (
		prevValueBytes []byte
		currentValue   *commonpb.MetadataValue
		currentCount   uint64
		decodeErr      error
	)

	err := walk(params.Reader, lower, upper, len(prefix), params.HorizonSequence, func(group []byte) bool {
		_, consumed, decErr := DecodeValue(group)
		if decErr != nil {
			decodeErr = fmt.Errorf("malformed metadata event group %x: %w", group, decErr)

			return false
		}

		currentValueBytes := group[:consumed]

		if bytes.Equal(currentValueBytes, prevValueBytes) {
			currentCount++

			return true
		}

		// Emit previous facet if any.
		if currentValue != nil {
			if len(result.Facets) >= pageSize {
				result.HasMore = true

				return false
			}

			result.Facets = append(result.Facets, InspectFacetEntry{Value: currentValue, Count: currentCount})
			result.markValue(prevValueBytes)
		}

		decoded, _, _ := DecodeValue(group)
		currentValue = decoded
		currentCount = 1
		prevValueBytes = make([]byte, len(currentValueBytes))
		copy(prevValueBytes, currentValueBytes)

		return true
	})
	if err != nil {
		return nil, fmt.Errorf("scanning metadata index events: %w", err)
	}

	if decodeErr != nil {
		return nil, decodeErr
	}

	// Emit last facet.
	if currentValue != nil && !result.HasMore {
		if len(result.Facets) < pageSize {
			result.Facets = append(result.Facets, InspectFacetEntry{Value: currentValue, Count: currentCount})
			result.markValue(prevValueBytes)
		} else {
			result.HasMore = true
		}
	}

	return result, nil
}

// inspectSummary performs a full scan to compute cardinality, min, max, and existence counts.
func inspectSummary(params InspectParams) (*InspectResult, error) {
	result := &InspectResult{}

	// Scan metadata index for cardinality, min, max.
	prefix := MetadataIndexPrefixV(params.KB, params.LedgerName, params.Namespace, params.MetadataKey, params.Version)
	upper := IncrementBytes(prefix)

	var (
		prevValueBytes []byte
		decodeErr      error
	)

	err := forEachLiveGroup(params.Reader, prefix, upper, len(prefix), params.HorizonSequence, func(group []byte) bool {
		_, consumed, decErr := DecodeValue(group)
		if decErr != nil {
			decodeErr = fmt.Errorf("malformed metadata event group %x: %w", group, decErr)

			return false
		}

		currentValueBytes := group[:consumed]

		if bytes.Equal(currentValueBytes, prevValueBytes) {
			return true
		}

		decoded, _, _ := DecodeValue(group)

		result.Cardinality++

		if result.Min == nil {
			result.Min = decoded
		}

		result.Max = decoded
		prevValueBytes = make([]byte, len(currentValueBytes))
		copy(prevValueBytes, currentValueBytes)

		return true
	})
	if err != nil {
		return nil, fmt.Errorf("scanning metadata index events: %w", err)
	}

	if decodeErr != nil {
		return nil, decodeErr
	}

	// Count entities with key (non-null).
	nonNullPrefix := EntityExistsNonNullPrefixV(params.KB, params.LedgerName, params.Namespace, params.MetadataKey, params.Version)
	result.EntitiesWithKey, err = countLiveGroups(params.Reader, nonNullPrefix, params.HorizonSequence)

	if err != nil {
		return nil, fmt.Errorf("counting non-null entities: %w", err)
	}

	// Count entities with null value.
	nullPrefix := EntityExistsNullPrefixV(params.KB, params.LedgerName, params.Namespace, params.MetadataKey, params.Version)
	result.EntitiesWithNull, err = countLiveGroups(params.Reader, nullPrefix, params.HorizonSequence)

	if err != nil {
		return nil, fmt.Errorf("counting null entities: %w", err)
	}

	return result, nil
}
