package query

import (
	"context"
	"fmt"
	"io"
	"math"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// GlobalLogPredicate compiles the supported LOGS conditions against complete
// native logs. The caller must scan one main-store snapshot in sequence order.
// Keeping this compiler separate from the ledger-local ID compiler prevents
// boolean leaves from silently mixing incompatible entity keys.
func GlobalLogPredicate(filter *commonpb.QueryFilter) (func(*commonpb.Log) bool, error) {
	return globalLogPredicate(filter, 0)
}

func globalLogPredicate(filter *commonpb.QueryFilter, depth int) (func(*commonpb.Log) bool, error) {
	if filter == nil {
		return func(*commonpb.Log) bool { return true }, nil
	}
	if depth >= MaxFilterDepth {
		return nil, ErrFilterTooDeep
	}
	if err := rejectInvalidCondition(commonpb.QueryTarget_QUERY_TARGET_LOGS, filter); err != nil {
		return nil, err
	}
	switch f := filter.GetFilter().(type) {
	case *commonpb.QueryFilter_Ledger:
		name, err := resolveString(f.Ledger.GetCond(), nil)
		if err != nil {
			return nil, err
		}

		return func(l *commonpb.Log) bool {
			apply := l.GetPayload().GetApply()

			return apply != nil && apply.GetLedgerName() == name
		}, nil
	case *commonpb.QueryFilter_LogId:
		if f.LogId.GetCond() == nil {
			return func(*commonpb.Log) bool { return true }, nil
		}
		bounds, err := resolveUintBounds(f.LogId.GetCond(), nil)
		if err != nil {
			return nil, err
		}

		return func(l *commonpb.Log) bool {
			apply := l.GetPayload().GetApply()

			return apply != nil && apply.GetLog() != nil && globalLogUintMatch(bounds, apply.GetLog().GetId())
		}, nil
	case *commonpb.QueryFilter_LogBuiltinUint:
		if f.LogBuiltinUint.GetField() != commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE {
			return nil, domain.NewFilterCompilationError("unsupported log builtin field: %v", f.LogBuiltinUint.GetField())
		}
		if f.LogBuiltinUint.GetCond() == nil {
			return func(*commonpb.Log) bool { return true }, nil
		}
		bounds, err := resolveUintBounds(f.LogBuiltinUint.GetCond(), nil)
		if err != nil {
			return nil, err
		}

		return func(l *commonpb.Log) bool {
			apply := l.GetPayload().GetApply()

			return apply != nil && apply.GetLog() != nil && globalLogUintMatch(bounds, apply.GetLog().GetDate().GetData())
		}, nil
	case *commonpb.QueryFilter_Not:
		child, err := globalLogPredicate(f.Not.GetFilter(), depth+1)
		if err != nil {
			return nil, err
		}

		return func(l *commonpb.Log) bool { return !child(l) }, nil
	case *commonpb.QueryFilter_And:
		children := make([]func(*commonpb.Log) bool, 0, len(f.And.GetFilters()))
		for _, part := range f.And.GetFilters() {
			child, err := globalLogPredicate(part, depth+1)
			if err != nil {
				return nil, err
			}
			children = append(children, child)
		}

		return func(l *commonpb.Log) bool {
			for _, child := range children {
				if !child(l) {
					return false
				}
			}

			return true
		}, nil
	case *commonpb.QueryFilter_Or:
		children := make([]func(*commonpb.Log) bool, 0, len(f.Or.GetFilters()))
		for _, part := range f.Or.GetFilters() {
			child, err := globalLogPredicate(part, depth+1)
			if err != nil {
				return nil, err
			}
			children = append(children, child)
		}

		return func(l *commonpb.Log) bool {
			for _, child := range children {
				if child(l) {
					return true
				}
			}

			return false
		}, nil
	default:
		return nil, domain.NewFilterCompilationError("unsupported global log condition: %T", filter.GetFilter())
	}
}

func globalLogUintMatch(b resolvedUintBounds, value uint64) bool {
	return !b.empty && (!b.hasMin || value >= b.min) && (!b.hasMax || value < b.max)
}

type globalLogCursor struct {
	ctx       context.Context
	iter      *pebble.Iterator
	reverse   bool
	started   bool
	remaining uint32
	match     func(*commonpb.Log) bool
}

func (c *globalLogCursor) Next() (*commonpb.Log, error) {
	if c.remaining == 0 {
		return nil, io.EOF
	}
	for {
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
		var ok bool
		switch {
		case !c.started:
			c.started = true
			if c.reverse {
				ok = c.iter.Last()
			} else {
				ok = c.iter.First()
			}
		case c.reverse:
			ok = c.iter.Prev()
		default:
			ok = c.iter.Next()
		}
		if !ok {
			if err := c.iter.Error(); err != nil {
				return nil, err
			}

			return nil, io.EOF
		}
		value, err := c.iter.ValueAndErr()
		if err != nil {
			return nil, err
		}
		log := new(commonpb.Log)
		if err := log.UnmarshalVT(value); err != nil {
			return nil, fmt.Errorf("decoding global log: %w", err)
		}
		if c.match(log) {
			c.remaining--

			return log, nil
		}
	}
}

func (c *globalLogCursor) Close() error { return c.iter.Close() }

// ReadGlobalLogs scans the authoritative native-log keyspace in global
// sequence order. Its memory is page-bounded; selective filters can still
// visit many nonmatching rows. A derived projection is required to bound work.
func ReadGlobalLogs(ctx context.Context, reader dal.PebbleReader, ledgerAlias string, after uint64, size uint32, reverse bool, filter *commonpb.QueryFilter) (cursor.Cursor[*commonpb.Log], error) {
	match, err := GlobalLogPredicate(filter)
	if err != nil {
		return nil, err
	}
	if ledgerAlias != "" {
		explicit := match
		match = func(l *commonpb.Log) bool {
			return l.GetPayload().GetApply().GetLedgerName() == ledgerAlias && explicit(l)
		}
	}
	if !reverse && after == math.MaxUint64 {
		return cursor.NewSliceCursor([]*commonpb.Log(nil)), nil
	}
	kb := dal.NewKeyBuilder()
	lower := kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).Build()
	upper := dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryLog)
	if after != 0 {
		kb = dal.NewKeyBuilder()
		key := kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(after).Build()
		if reverse {
			upper = key
		} else {
			kb = dal.NewKeyBuilder()
			lower = kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(after + 1).Build()
		}
	}
	iter, err := dal.NewBoundedIter(reader, lower, upper)
	if err != nil {
		return nil, err
	}

	return &globalLogCursor{ctx: ctx, iter: iter, reverse: reverse, remaining: size, match: match}, nil
}
