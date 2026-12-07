package auditreplay

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/metric"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type pebbleReplayFixture struct{ *dal.Store }

func (p pebbleReplayFixture) OpenScan(lower, upper []byte) (dal.OrderedIterator, error) {
	handle, err := p.NewDirectReadHandle()
	if err != nil {
		return nil, err
	}
	iter, err := dal.NewBoundedIter(handle, lower, upper)
	if err != nil {
		return nil, errors.Join(err, handle.Close())
	}

	return fixtureScan{OrderedIterator: iter, handle: handle}, nil
}

type fixtureScan struct {
	dal.OrderedIterator

	handle *dal.ReadHandle
}

func (s fixtureScan) Close() error { return errors.Join(s.OrderedIterator.Close(), s.handle.Close()) }

// newScratchStore retains the original Pebble fixture for parity and
// failure injection tests. The production checker only opens ordered files.
func newScratchStore(dir string, logger logging.Logger, meter metric.Meter, config Config) (*dal.Store, error) {
	options := dal.DefaultConfig()
	options.DisableWAL = true
	options.CacheSize = config.BlockCacheBytes
	options.MemTableSize = config.MemTableBytes

	return dal.NewStore(dir, logger, meter, options)
}

type pebbleReplayStorage struct {
	store   *dal.Store
	reader  *dal.ReadHandle
	cleanup func() error
}

func (s *pebbleReplayStorage) newWrite() *dal.WriteSession      { return s.store.OpenWriteSession() }
func (s *pebbleReplayStorage) appendLogs([]*commonpb.Log) error { return nil }

func (s *pebbleReplayStorage) finish(ctx context.Context) (cursor.Cursor[*commonpb.Log], dal.OrderedReader, error) {
	reader, err := s.store.NewDirectReadHandle()
	if err != nil {
		return nil, nil, err
	}
	logs, err := query.ReadLogsSince(ctx, reader, 0)
	if err != nil {
		return nil, nil, errors.Join(err, reader.Close())
	}
	s.reader = reader

	return logs, dal.OrderedPebble(reader), nil
}

func (s *pebbleReplayStorage) Close() error {
	var err error
	if s.reader != nil {
		err = s.reader.Close()
	}

	err = errors.Join(err, s.store.Close())
	if s.cleanup != nil {
		err = errors.Join(err, s.cleanup())
	}

	return err
}

func newPebbleFixtureReplayer(logger logging.Logger, meter metric.Meter, store *dal.Store, replayCache *cache.Cache, setup replaySetup) (*Replayer, error) {
	setup.PersistLogs = true

	return newReplayer(logger, meter, replayCache, setup, &pebbleReplayStorage{store: store})
}
