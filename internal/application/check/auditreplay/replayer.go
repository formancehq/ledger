package auditreplay

import (
	"context"
	"errors"
	"fmt"
	"os"

	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// New opens a disposable checker store and installs its read-through policy
// on an isolated audit replayer.
func New(ctx context.Context, logger logging.Logger, auditKey string, config Config) (*state.AuditReplayer, error) {
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid audit replay configuration: %w", err)
	}

	dir, err := os.MkdirTemp("", "checker-audit-replay-*")
	if err != nil {
		return nil, fmt.Errorf("creating audit replay directory: %w", err)
	}

	replayer, _, err := newInDirectory(ctx, logger, auditKey, config, dir)

	return replayer, err
}

// newInDirectory takes ownership of an empty scratch directory and returns
// the isolated replayer and its cache.
func newInDirectory(ctx context.Context, logger logging.Logger, auditKey string, config Config, dir string) (*state.AuditReplayer, *cache.Cache, error) {
	cleanup := func() error { return os.RemoveAll(dir) }
	meter := noop.NewMeterProvider().Meter("checker.audit_replay")
	c, err := cache.New(config.RotationInterval, meter)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("creating audit replay cache: %w", err), cleanup())
	}

	ordered, err := openOrderedScratch(ctx, dir, config)
	if err != nil {
		return nil, nil, errors.Join(err, cleanup())
	}
	logs, err := openLogSpool(dir)
	if err != nil {
		return nil, nil, errors.Join(err, ordered.Close(), cleanup())
	}
	setup := scratchSetup(ordered, config)
	setup.LogStore = logs
	setup.Scratch = ordered
	replayer, err := state.NewAuditReplayer(logger, auditKey, nil, c, setup, cleanup)
	if err != nil {
		return nil, nil, errors.Join(err, logs.Close(), ordered.Close(), cleanup())
	}

	return replayer, c, nil
}

func scratchSetup(store dal.OrderedReader, config Config) state.AuditReplaySetup {
	return state.AuditReplaySetup{
		ConfigureDerived: func(reg *state.StateRegistry, derived *state.DerivedRegistry) {
			useScratchReadThrough(reg, derived, store, config)
		},
		ReadReversionWord:   newReversionWordReader(store),
		SigningIndex:        &signingIndex{scratch: store},
		AccountTypes:        accountTypeIndex{scratch: store},
		MetadataSchema:      metadataSchemaIndex{scratch: store},
		TransactionMetadata: transactionMetadataIndex{scratch: store},
		ReadLiveCheckpoint: func(id uint64) (bool, error) {
			checkpoint, err := query.ReadQueryCheckpoint(store, id)

			return checkpoint != nil, err
		},
	}
}
