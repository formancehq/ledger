package usagebuilder

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

type auditItemFaultReader struct {
	dal.PebbleReader

	items    *pebble.DB
	firstKey []byte
	armed    *atomic.Bool
}

func (r auditItemFaultReader) NewIter(opts *pebble.IterOptions) (*pebble.Iterator, error) {
	if opts == nil || !bytes.HasPrefix(opts.LowerBound, dal.DefaultBucketKey(dal.BucketZoneHistory, dal.SubHistoryAuditItem)) {
		return r.PebbleReader.NewIter(opts)
	}
	opts.SkipPoint = func(key []byte) bool {
		if r.armed != nil && bytes.Equal(key, r.firstKey) {
			r.armed.Store(true)
		}

		return false
	}

	return r.items.NewIter(opts)
}

func TestUsageCursorRetriesAfterAuditItemIteratorFails(t *testing.T) {
	t.Parallel()

	var armed atomic.Bool
	var failures atomic.Int32
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
		if armed.Load() && op.Kind == errorfs.OpFileReadAt {
			failures.Add(1)

			return errorfs.ErrInjected
		}

		return nil
	}))
	cache := pebble.NewCache(0)
	t.Cleanup(cache.Unref)
	opts := &pebble.Options{FS: fs, Cache: cache, DisableAutomaticCompactions: true}
	opts.Levels[0].BlockSize = 1
	db, err := pebble.Open("test", opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	const ledger = "ledger"
	primary, usage := newUsageTestStores(t)
	postings := []*commonpb.Posting{usagePosting("world", "account", "USD", 1)}
	order := createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{Postings: postings})
	seedAuditData(t, primary, []seedAuditEntry{{
		seq: 1, success: true,
		items: []seedAuditItem{
			{order: order, logSeq: 1, log: createdTxLog(1, ledger, nil, postings, nil)},
			{order: order, logSeq: 2, log: createdTxLog(2, ledger, nil, postings, nil)},
		},
	}})
	handle, err := primary.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handle.Close()) })

	for index := range uint32(2) {
		key := usageColdAuditItemKey(1, index)
		item, err := dal.GetValue(handle, key)
		require.NoError(t, err)
		require.NotEmpty(t, item)
		require.NoError(t, db.Set(key, item, pebble.NoSync))
	}
	require.NoError(t, db.Flush())

	reader := auditItemFaultReader{PebbleReader: handle, items: db, firstKey: usageColdAuditItemKey(1, 0), armed: &armed}
	builder := newTestBuilder(primary, usage, 2)
	// Arm the fault once the iterator reaches the first valid item's block.
	cursor, err := builder.processAuditEntriesFrom(t.Context(), reader, 0, time.Time{})
	require.ErrorIs(t, err, errorfs.ErrInjected)
	require.ErrorContains(t, err, "iterating audit items")
	require.EqualValues(t, 1, failures.Load())
	require.Zero(t, cursor)
	progress, err := usage.ReadProgress()
	require.NoError(t, err)
	require.Zero(t, progress)
	count, err := usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	require.Zero(t, count)

	armed.Store(false)
	reader.armed = nil
	cursor, err = builder.processAuditEntriesFrom(t.Context(), reader, cursor, time.Time{})
	require.NoError(t, err)
	require.EqualValues(t, 1, cursor)
	progress, err = usage.ReadProgress()
	require.NoError(t, err)
	require.Equal(t, cursor, progress)
	count, err = usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
	require.EqualValues(t, 1, failures.Load())
}
