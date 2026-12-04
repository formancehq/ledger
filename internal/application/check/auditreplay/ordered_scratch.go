package auditreplay

import (
	"context"
	"io"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/application/check/scratch"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type orderedScratch struct {
	tree    *scratch.Tree
	journal *scratch.Journal
}

func openOrderedScratch(ctx context.Context, dir string, config Config) (*orderedScratch, error) {
	tree, err := scratch.OpenWithCache(ctx, dir, int(config.BlockCacheBytes))
	if err != nil {
		return nil, err
	}

	batchBytes := int(config.MemTableBytes) // #nosec G115 -- Config validation limits this to 1 GiB.

	return &orderedScratch{tree: tree, journal: scratch.NewJournal(tree, dir, batchBytes)}, nil
}

type closedValue struct{}

func (closedValue) Close() error { return nil }

func (s *orderedScratch) Get(key []byte) ([]byte, io.Closer, error) {
	value, exists, err := s.tree.Get(key)
	if err != nil {
		return nil, nil, err
	}
	if !exists {
		return nil, nil, pebble.ErrNotFound
	}

	return value, closedValue{}, nil
}

func (s *orderedScratch) OpenScan(lower, upper []byte) (dal.OrderedIterator, error) {
	return s.tree.Iter(lower, upper), nil
}

func (s *orderedScratch) NewReplayWrite() *dal.WriteSession {
	return dal.NewScratchWriteSession(s.journal.NewBatch())
}

func (s *orderedScratch) FinishWrites() {
	const comparisonPageCacheBytes = 1 << 20

	s.journal = nil
	s.tree.ReleaseWriteMemory(comparisonPageCacheBytes)
}

func (s *orderedScratch) Close() error { return s.tree.Close() }
