package auditreplay

import (
	"errors"
	"fmt"
	"os"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/pebblecfg"
)

// New opens a disposable checker store and installs its read-through policy
// on an isolated audit replayer.
func New(logger logging.Logger, auditKey string, config Config) (*state.AuditReplayer, error) {
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid audit replay configuration: %w", err)
	}

	dir, err := os.MkdirTemp("", "checker-audit-replay-*")
	if err != nil {
		return nil, fmt.Errorf("creating audit replay directory: %w", err)
	}

	replayer, _, err := newInDirectory(logger, auditKey, config, dir)

	return replayer, err
}

// newInDirectory takes ownership of an empty scratch directory and returns
// the isolated replayer and its cache.
func newInDirectory(logger logging.Logger, auditKey string, config Config, dir string) (*state.AuditReplayer, *cache.Cache, error) {
	cleanup := func() error { return os.RemoveAll(dir) }
	meter := noop.NewMeterProvider().Meter("checker.audit_replay")
	c, err := cache.New(config.RotationInterval, meter)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("creating audit replay cache: %w", err), cleanup())
	}

	store, err := newScratchStore(dir, logger, meter, config)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("creating audit replay store: %w", err), cleanup())
	}

	configure := func(reg *state.StateRegistry, derived *state.DerivedRegistry) {
		useScratchReadThrough(reg, derived, store, config)
	}
	replayer, err := state.NewAuditReplayer(logger, auditKey, store, c, configure, cleanup)
	if err != nil {
		return nil, nil, errors.Join(err, store.Close(), cleanup())
	}

	return replayer, c, nil
}

func newScratchStore(dir string, logger logging.Logger, meter metric.Meter, config Config) (*dal.Store, error) {
	storeConfig := dal.DefaultConfig()
	// The checker never reopens this store. Omitting the WAL avoids a
	// scratch WAL-rotation failure while preserving read-after-write.
	storeConfig.DisableWAL = true
	storeConfig.CacheSize = config.BlockCacheBytes
	storeConfig.MemTableSize = config.MemTableBytes
	storeConfig.MemTableStopWritesThreshold = 2
	storeConfig.TargetFileSize = 16 << 20
	storeConfig.LBaseMaxBytes = 64 << 20
	storeConfig.MaxConcurrentCompactions = 1
	storeConfig.Compression = pebblecfg.LevelCompression{
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
	}

	return dal.NewStore(dir, logger, meter, storeConfig)
}
