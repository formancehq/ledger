package usagestore

import (
	"context"
	"fmt"
	"math"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// RegisterMetrics registers Pebble-internal metrics for the usage store.
// Mirrors readstore.Store.RegisterMetrics with a "usagestore." namespace so
// operators can see LSM state, cache hit rates, and memtable pressure per
// secondary store.
func (s *Store) RegisterMetrics(m metric.Meter) (metric.Registration, error) {
	levelBytes, err := m.Int64ObservableGauge(
		"usagestore.level.size",
		metric.WithDescription("Total bytes in each Pebble level"),
		metric.WithUnit("By"),
	)
	if err != nil {
		return nil, fmt.Errorf("creating usagestore.level.size gauge: %w", err)
	}

	memtableBytes, err := m.Int64ObservableGauge(
		"usagestore.memtable.size",
		metric.WithDescription("Current memtable size in bytes"),
		metric.WithUnit("By"),
	)
	if err != nil {
		return nil, fmt.Errorf("creating usagestore.memtable.size gauge: %w", err)
	}

	cacheHits, err := m.Int64ObservableCounter(
		"usagestore.cache.hits",
		metric.WithDescription("Block cache hits"),
		metric.WithUnit("{hit}"),
	)
	if err != nil {
		return nil, fmt.Errorf("creating usagestore.cache.hits counter: %w", err)
	}

	cacheMisses, err := m.Int64ObservableCounter(
		"usagestore.cache.misses",
		metric.WithDescription("Block cache misses"),
		metric.WithUnit("{miss}"),
	)
	if err != nil {
		return nil, fmt.Errorf("creating usagestore.cache.misses counter: %w", err)
	}

	return m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		metrics := s.db.Metrics()

		for i, level := range metrics.Levels {
			o.ObserveInt64(levelBytes, level.TablesSize,
				metric.WithAttributes(attribute.Int("level", i)))
		}

		o.ObserveInt64(memtableBytes, int64(min(metrics.MemTable.Size, math.MaxInt64))) // #nosec G115 -- The metric is capped to the signed instrument range.
		o.ObserveInt64(cacheHits, metrics.BlockCache.Hits)
		o.ObserveInt64(cacheMisses, metrics.BlockCache.Misses)

		return nil
	}, levelBytes, memtableBytes, cacheHits, cacheMisses)
}
