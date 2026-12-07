package auditreplay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// New opens a disposable checker store and installs its read-through policy
// on an isolated audit replayer.
func New(ctx context.Context, logger logging.Logger, config Config) (*Replayer, error) {
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid audit replay configuration: %w", err)
	}

	dir, err := os.MkdirTemp("", "checker-audit-replay-*")
	if err != nil {
		return nil, fmt.Errorf("creating audit replay directory: %w", err)
	}

	replayer, _, err := newInDirectory(ctx, logger, config, dir)

	return replayer, err
}

// newInDirectory takes ownership of an empty scratch directory and returns
// the isolated replayer and its cache.
func newInDirectory(ctx context.Context, logger logging.Logger, config Config, dir string) (*Replayer, *cache.Cache, error) {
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
	storage := &fileReplayStorage{scratch: ordered, logs: logs, cleanup: cleanup}
	replayer, err := newReplayer(logger, meter, c, scratchSetup(ordered, config), storage)
	if err != nil {
		return nil, nil, errors.Join(err, storage.Close())
	}

	return replayer, c, nil
}

func scratchSetup(store dal.OrderedReader, config Config) replaySetup {
	return replaySetup{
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

// replayStorage owns both the expected log stream and the derived projections.
// Finish transfers the log cursor but leaves the projections open.
type replayStorage interface {
	newWrite() *dal.WriteSession
	appendLogs([]*commonpb.Log) error
	finish(context.Context) (cursor.Cursor[*commonpb.Log], dal.OrderedReader, error)
	Close() error
}

type fileReplayStorage struct {
	scratch *orderedScratch
	logs    *logSpool
	cleanup func() error
}

func (s *fileReplayStorage) newWrite() *dal.WriteSession           { return s.scratch.NewReplayWrite() }
func (s *fileReplayStorage) appendLogs(logs []*commonpb.Log) error { return s.logs.Append(logs) }
func (s *fileReplayStorage) finish(ctx context.Context) (cursor.Cursor[*commonpb.Log], dal.OrderedReader, error) {
	logs, err := s.logs.Finish(ctx)
	if err != nil {
		return nil, nil, err
	}
	s.scratch.FinishWrites()

	return logs, s.scratch, nil
}

func (s *fileReplayStorage) Close() error {
	return errors.Join(s.logs.Close(), s.scratch.Close(), s.cleanup())
}

// Replayer owns the checker-specific storage and cache lifecycle. It accepts
// only proposals that the checker has already authenticated against history.
type Replayer struct {
	executor        *proposalExecutor
	storage         replayStorage
	cache           *cache.Cache
	signingCascades auditReplaySigningCascades
	sequence        uint64
	logErr          error
}

func newReplayer(logger logging.Logger, meter metric.Meter, c *cache.Cache, setup replaySetup, storage replayStorage) (*Replayer, error) {
	executor, err := newProposalExecutor(logger, meter, c, storage.newWrite, setup)
	if err != nil {
		return nil, err
	}
	cascades, _ := setup.SigningIndex.(auditReplaySigningCascades)

	return &Replayer{executor: executor, storage: storage, cache: c, signingCascades: cascades}, nil
}

// Replay executes a verified proposal. Logs are read-only and borrowed until
// the next call. The checker spools them before rotating the cache.
func (r *Replayer) Replay(at *commonpb.Timestamp, orders []*raftcmdpb.Order, requiredCapabilities ...uint32) ([]*commonpb.Log, error) {
	return r.ReplayStream(at, func(yield func(*raftcmdpb.Order) bool) error {
		slices.Values(orders)(yield)

		return nil
	}, requiredCapabilities...)
}

// OrderVisit reads the proposal from the beginning on each call. It stops
// when yield returns false and propagates errors encountered while reading.
type OrderVisit func(yield func(*raftcmdpb.Order) bool) error

// ReplayStream replays an authenticated proposal without retaining its input
// orders. Both passes must read the same pinned source in proposal order.
func (r *Replayer) ReplayStream(at *commonpb.Timestamp, visit OrderVisit, requiredCapabilities ...uint32) ([]*commonpb.Log, error) {
	if err := r.ready(); err != nil {
		return nil, err
	}
	logs, err := r.executor.executeStream(at, visit, requiredCapabilities...)
	if err != nil {
		return nil, err
	}
	if err := r.storage.appendLogs(logs); err != nil {
		r.logErr = fmt.Errorf("writing expected audit replay logs: %w", err)

		return nil, r.logErr
	}
	r.sequence++
	r.cache.CheckRotationNeeded(r.sequence)

	return logs, nil
}

func (r *Replayer) ready() error {
	if r.storage == nil {
		return errors.New("audit replayer no longer owns its store")
	}
	if r.logErr != nil {
		return r.logErr
	}

	return r.executor.err()
}

func (r *Replayer) release() {
	r.executor, r.storage, r.cache, r.signingCascades = nil, nil, nil, nil
}

func (r *Replayer) Close() error {
	if r.storage == nil {
		return nil
	}
	err := r.storage.Close()
	r.release()

	return err
}

// Finish transfers the immutable projections and log cursor to the result.
func (r *Replayer) Finish(ctx context.Context) (*Result, error) {
	if err := r.ready(); err != nil {
		return nil, err
	}
	logs, reader, err := r.storage.finish(ctx)
	if err != nil {
		return nil, err
	}
	result := &Result{Cursor: logs, reader: reader, storage: r.storage, signingCascades: r.signingCascades}
	r.release()

	return result, nil
}

// Result owns the completed scratch state. Close all projection iterators
// before closing the result.
type Result struct {
	cursor.Cursor[*commonpb.Log]

	reader          dal.OrderedReader
	storage         replayStorage
	signingCascades auditReplaySigningCascades
}

func (r *Result) VisitSigningCascade(ctx context.Context, sequence uint64, visit func(string)) (bool, error) {
	if r.signingCascades == nil {
		return false, nil
	}

	return r.signingCascades.VisitCascade(ctx, r.reader, sequence, visit)
}

// CloseLogs releases the log scan while keeping the final projections readable.
func (r *Result) CloseLogs() error {
	if r.Cursor == nil {
		return nil
	}
	err := r.Cursor.Close()
	r.Cursor = nil

	return err
}

func (r *Result) Close() error {
	if r.storage == nil {
		return nil
	}
	err := errors.Join(r.CloseLogs(), r.storage.Close())
	r.storage, r.reader, r.signingCascades = nil, nil, nil

	return err
}

func (r *Result) Reader() dal.OrderedReader { return r.reader }
