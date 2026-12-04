package auditreplay

import (
	"errors"

	"go.opentelemetry.io/otel/metric"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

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
