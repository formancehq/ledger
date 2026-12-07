package query

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// GlobalLogIndexCandidatePossible reports whether a filter has a positive
// indexed constraint that can safely narrow its complete result set. A NOT
// alone needs the native universe and must not wait for the read projection.
func GlobalLogIndexCandidatePossible(filter *commonpb.QueryFilter) bool {
	if filter == nil {
		return false
	}
	switch f := filter.GetFilter().(type) {
	case *commonpb.QueryFilter_Ledger:
		return true
	case *commonpb.QueryFilter_LogId:
		return f.LogId.GetCond() != nil
	case *commonpb.QueryFilter_LogBuiltinUint:
		return f.LogBuiltinUint.GetCond() != nil
	case *commonpb.QueryFilter_And:

		return slices.ContainsFunc(f.And.GetFilters(), GlobalLogIndexCandidatePossible)
	case *commonpb.QueryFilter_Or:
		if len(f.Or.GetFilters()) == 0 {
			return false
		}
		for _, child := range f.Or.GetFilters() {
			if !GlobalLogIndexCandidatePossible(child) {
				return false
			}
		}

		return true
	default:
		return false
	}
}

// globalLogCandidates is nil when a predicate cannot narrow the native-log
// universe. A non-nil empty slice means that the indexed predicate is empty.
func globalLogCandidates(ctx context.Context, reader dal.PebbleReader, filter *commonpb.QueryFilter, depth int, pin uint64) ([]uint64, error) {
	if filter == nil {
		return nil, nil
	}
	if depth >= MaxFilterDepth {
		return nil, ErrFilterTooDeep
	}
	switch f := filter.GetFilter().(type) {
	case *commonpb.QueryFilter_Ledger:
		name, err := resolveString(f.Ledger.GetCond(), nil)
		if err != nil {
			return nil, err
		}
		if len(name) > dal.LedgerNameFixedSize {
			return nil, nil // the fixed-width key would silently truncate the name
		}

		return globalLogIndexRange(ctx, reader, readstore.GlobalLogLedgerPrefix(dal.NewKeyBuilder(), name), nil, pin)
	case *commonpb.QueryFilter_LogId:
		if f.LogId.GetCond() == nil {
			return nil, nil
		}
		bounds, err := resolveUintBounds(f.LogId.GetCond(), nil)
		if err != nil {
			return nil, err
		}

		return globalLogUintCandidates(ctx, reader, readstore.GlobalLogIDPrefix(dal.NewKeyBuilder(), 0)[:2], bounds, pin)
	case *commonpb.QueryFilter_LogBuiltinUint:
		if f.LogBuiltinUint.GetCond() == nil {
			return nil, nil
		}
		bounds, err := resolveUintBounds(f.LogBuiltinUint.GetCond(), nil)
		if err != nil {
			return nil, err
		}

		return globalLogUintCandidates(ctx, reader, readstore.GlobalLogDatePrefix(dal.NewKeyBuilder()), bounds, pin)
	case *commonpb.QueryFilter_Not:
		return nil, nil // a complement needs the complete native-log universe
	case *commonpb.QueryFilter_And:
		var selected []uint64
		for _, child := range f.And.GetFilters() {
			seqs, err := globalLogCandidates(ctx, reader, child, depth+1, pin)
			if err != nil {
				return nil, err
			}
			if seqs != nil && (selected == nil || len(seqs) < len(selected)) {
				selected = seqs
			}
		}

		return selected, nil // full predicate checks every selected candidate
	case *commonpb.QueryFilter_Or:
		if len(f.Or.GetFilters()) == 0 {
			return []uint64{}, nil
		}
		all := make([]uint64, 0)
		for _, child := range f.Or.GetFilters() {
			seqs, err := globalLogCandidates(ctx, reader, child, depth+1, pin)
			if err != nil {
				return nil, err
			}
			if seqs == nil {
				return nil, nil
			}
			all = append(all, seqs...)
		}
		slices.Sort(all)

		return slices.Compact(all), nil
	default:
		return nil, nil // GlobalLogPredicate performs precise validation
	}
}

func globalLogUintCandidates(ctx context.Context, reader dal.PebbleReader, prefix []byte, bounds resolvedUintBounds, pin uint64) ([]uint64, error) {
	if bounds.empty {
		return []uint64{}, nil
	}
	lower := append([]byte(nil), prefix...)
	if bounds.hasMin {
		lower = binary.BigEndian.AppendUint64(lower, bounds.min)
	}
	upper := readstore.IncrementBytes(prefix)
	if bounds.hasMax {
		upper = binary.BigEndian.AppendUint64(append([]byte(nil), prefix...), bounds.max)
	}

	return globalLogIndexRange(ctx, reader, lower, upper, pin)
}

func globalLogIndexRange(ctx context.Context, reader dal.PebbleReader, lower, upper []byte, pin uint64) ([]uint64, error) {
	if upper == nil {
		upper = readstore.IncrementBytes(lower)
	}
	iter, err := reader.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()
	wantWidth := 2 + 8 + 8
	if len(lower) > 1 && lower[1] == readstore.GlobalLogPropertyLedger {
		wantWidth = 2 + dal.LedgerNameFixedSize + 8
	}
	seqs := make([]uint64, 0)
	for ok := iter.First(); ok; ok = iter.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := iter.Key()
		if len(key) != wantWidth {
			return nil, fmt.Errorf("invalid global log index key width %d, want %d", len(key), wantWidth)
		}
		seq := binary.BigEndian.Uint64(key[len(key)-8:])
		if seq <= pin {
			seqs = append(seqs, seq)
		}
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	slices.Sort(seqs)

	return slices.Compact(seqs), nil
}

// ReadGlobalLogsIndexed uses a complete aligned projection to narrow the
// native-log scan. Unsupported candidate shapes retain the scan path.
func ReadGlobalLogsIndexed(ctx context.Context, main dal.PebbleReader, index dal.PebbleReader, ledgerAlias string, after uint64, size uint32, reverse bool, filter *commonpb.QueryFilter, pin uint64) (cursor.Cursor[*commonpb.Log], error) {
	if size == 0 {
		return cursor.NewSliceCursor([]*commonpb.Log(nil)), nil
	}
	if len(ledgerAlias) > dal.LedgerNameFixedSize {
		return ReadGlobalLogs(ctx, main, ledgerAlias, after, size, reverse, filter)
	}
	match, err := GlobalLogPredicate(filter)
	if err != nil {
		return nil, err
	}
	var candidates []uint64
	if ledgerAlias != "" {
		candidates, err = globalLogIndexRange(ctx, index, readstore.GlobalLogLedgerPrefix(dal.NewKeyBuilder(), ledgerAlias), nil, pin)
	} else {
		candidates, err = globalLogCandidates(ctx, index, filter, 0, pin)
	}
	if err != nil {
		return nil, err
	}
	if candidates == nil {
		return ReadGlobalLogs(ctx, main, ledgerAlias, after, size, reverse, filter)
	}
	if reverse {
		slices.Reverse(candidates)
	}
	logs := make([]*commonpb.Log, 0, min(int(size), 1024))
	remaining := size
	for _, seq := range candidates {
		if after != 0 && ((!reverse && seq <= after) || (reverse && seq >= after)) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		log, err := ReadLogBySequence(ctx, main, seq)
		if err != nil {
			return nil, err
		}
		if log == nil {
			return nil, fmt.Errorf("indexed global log sequence %d missing from main snapshot", seq)
		}
		if ledgerAlias != "" && log.GetPayload().GetApply().GetLedgerName() != ledgerAlias {
			return nil, fmt.Errorf("indexed global log sequence %d has wrong ledger", seq)
		}
		if match(log) {
			logs = append(logs, log)
			remaining--
			if remaining == 0 {
				break
			}
		}
	}

	return cursor.NewSliceCursor(logs), nil
}
