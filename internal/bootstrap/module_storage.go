package bootstrap

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.uber.org/fx"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/spool"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

func provideMainStore(cfg Config, meterProvider metric.MeterProvider, logger logging.Logger) (*dal.Store, error) {
	if !cfg.Restore {
		if err := validateRestoredStorageSchema(cfg.DataDir); err != nil {
			return nil, fmt.Errorf("configuration safety check failed: %w", err)
		}
	}
	store, err := dal.NewStore(
		cfg.DataDir,
		logger,
		meterProvider.Meter("pebble.runtime_store"),
		cfg.PebbleConfig,
	)
	if err != nil {
		return nil, err
	}

	if !cfg.Restore {
		logger.Infof("Validating persisted configuration...")

		configStart := time.Now()

		err := ValidateOrPersistConfig(store, cfg, logger, cfg.UnsafeSkipConfigValidation)
		if err != nil {
			_ = store.Close()

			return nil, fmt.Errorf("configuration safety check failed: %w", err)
		}

		logger.WithFields(map[string]any{
			"duration": time.Since(configStart).String(),
		}).Infof("Configuration validation done")
	}

	return store, nil
}

func provideSpool(cfg Config, logger logging.Logger) (*spool.Default, error) {
	return spool.NewDefault(spool.DefaultSpoolConfig{
		Dir:             filepath.Join(cfg.DataDir, "spool"),
		SegmentMaxBytes: cfg.SpoolSegmentMaxBytes,
		Logger: logger.WithFields(map[string]any{
			"cmp": "spool",
		}),
	})
}

func provideReadStore(cfg Config, logger logging.Logger) (*readstore.Store, error) {
	dir := cfg.ReadIndexConfig.Dir
	if dir == "" {
		dir = filepath.Join(cfg.DataDir, "read-indexes")
	}

	return readstore.New(dir, logger, cfg.ReadIndexConfig.PebbleConfig)
}

// Usage store (Pebble) — dedicated secondary store for the
// usagebuilder projections. Kept physically separate from the
// readstore so an operational reset is just a directory drop and
// the builder re-derives every counter from the audit chain.
func provideUsageStore(cfg Config, logger logging.Logger) (*usagestore.Store, error) {
	dir := filepath.Join(cfg.DataDir, "usage")

	return usagestore.New(dir, logger, usagestore.DefaultConfig())
}

func registerStorageLifecycle(
	lc fx.Lifecycle,
	runtime *dal.Store,
	wal *wal.DefaultWAL,
	rs *readstore.Store,
	us *usagestore.Store,
	sp *spool.Default,
	cfg Config,
	logger logging.Logger,
) {
	lc.Append(fx.Hook{
		OnStop: func(ctx context.Context) error {
			return wal.Close()
		},
	})
	lc.Append(fx.Hook{
		OnStop: func(_ context.Context) error {
			return runtime.Close()
		},
	})
	lc.Append(fx.Hook{
		OnStop: func(_ context.Context) error {
			return rs.Close()
		},
	})
	lc.Append(fx.Hook{
		OnStop: func(_ context.Context) error {
			return us.Close()
		},
	})
}

func registerReadStoreMetrics(lc fx.Lifecycle, rs *readstore.Store, meterProvider metric.MeterProvider) error {
	registerReadStoreMetricsLifecycle(lc, rs, meterProvider)

	return nil
}

func registerUsageStoreMetrics(lc fx.Lifecycle, us *usagestore.Store, meterProvider metric.MeterProvider) error {
	registerUsageStoreMetricsLifecycle(lc, us, meterProvider)

	return nil
}
