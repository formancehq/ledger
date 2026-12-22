package usagebuilder

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

// ---------------------------------------------------------------------------
// Fixture-seeding harness
//
// processAuditEntries reads, per audit sequence, from the PRIMARY pebble store:
//   - the auditpb.AuditEntry             ([BucketZoneHistory][SubHistoryAudit][seq BE8])
//   - its auditpb.AuditItem(s)           ([BucketZoneHistory][SubHistoryAuditItem][seq BE8][idx BE4])
//   - each referenced commonpb.Log      ([BucketZoneHistory][SubHistoryLog][logSeq BE8])
//
// The FSM write helpers that produce these rows (state.batch.go) are
// unexported, so we mirror their key layouts here with the DAL key builder —
// the same layouts query/audit.go and query/log.go
// read back. Only structurally-sufficient fields are set: processAuditEntries
// does not verify the hash chain (only the checker does), so a minimal but
// valid (Sequence / Success / items referencing valid log sequences) fixture
// drives every path.

// ---------------------------------------------------------------------------

func newUsageTestStores(t *testing.T) (*dal.Store, *usagestore.Store) {
	t.Helper()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meter := noop.NewMeterProvider().Meter("test")

	primary, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = primary.Close() })

	usage, err := usagestore.New(t.TempDir(), logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = usage.Close() })

	return primary, usage
}

func usageColdAuditKey(seq uint64) []byte {
	return dal.NewKeyBuilder().
		PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).
		PutUint64(seq).
		Build()
}

func usageColdAuditItemKey(seq uint64, idx uint32) []byte {
	return dal.NewKeyBuilder().
		PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAuditItem).
		PutUint64(seq).
		PutUint32(idx).
		Build()
}

func usageColdLogKey(seq uint64) []byte {
	return dal.NewKeyBuilder().
		PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryLog).
		PutUint64(seq).
		Build()
}

// touchedVolume builds a (account, asset, color) volume identity tuple.
type testTouchedVolume struct{ Account, Asset, Color string }
type usageLogFixture struct {
	log     *commonpb.Log
	volumes []*testTouchedVolume
}

func touchedVolume(account, asset, color string) *testTouchedVolume {
	return &testTouchedVolume{Account: account, Asset: asset, Color: color}
}

// usagePosting builds a posting for the transaction payload — the posting
// count is derived from len(Transaction.Postings) on the produced log.
func usagePosting(source, destination, asset string, amount uint64) *commonpb.Posting {
	return &commonpb.Posting{
		Source:      source,
		Destination: destination,
		Asset:       asset,
		Amount:      commonpb.NewUint256FromUint64(amount),
	}
}

// createdTxLog builds an Apply log carrying a CreatedTransaction plus the new
// persisted-cell annotation list on LedgerLog (what
// readLog / applyVolumeAnnotations consume).
func createdTxLog(
	seq uint64,
	ledger string,
	ts *commonpb.Timestamp,
	postings []*commonpb.Posting,
	newKept []*testTouchedVolume,
) *usageLogFixture {
	return &usageLogFixture{volumes: newKept, log: &commonpb.Log{
		Sequence: seq,
		Payload: &commonpb.LogPayload{
			Type: &commonpb.LogPayload_Apply{
				Apply: &commonpb.ApplyLedgerLog{
					LedgerName: ledger,
					Log: &commonpb.LedgerLog{
						Id: seq,
						Data: &commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: &commonpb.Transaction{
										Id:        seq,
										Postings:  postings,
										Timestamp: ts,
									},
								},
							},
						},
					},
				},
			},
		},
	}}
}

// revertedTxLog builds an Apply log carrying a RevertedTransaction plus the
// volume-annotation lists.
func revertedTxLog(
	seq uint64,
	ledger string,
	ts *commonpb.Timestamp,
	postings []*commonpb.Posting,
	newKept []*testTouchedVolume,
) *usageLogFixture {
	return &usageLogFixture{volumes: newKept, log: &commonpb.Log{
		Sequence: seq,
		Payload: &commonpb.LogPayload{
			Type: &commonpb.LogPayload_Apply{
				Apply: &commonpb.ApplyLedgerLog{
					LedgerName: ledger,
					Log: &commonpb.LedgerLog{
						Id: seq,
						Data: &commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
								RevertedTransaction: &commonpb.RevertedTransaction{
									RevertTransaction: &commonpb.Transaction{
										Id:        seq,
										Postings:  postings,
										Timestamp: ts,
									},
								},
							},
						},
					},
				},
			},
		},
	}}
}

// createTxOrder wraps a CreateTransactionOrder in an Order the way the FSM
// serializes it into an AuditItem (raftcmdpb.Order → SerializedOrder).
func createTxOrder(ledger string, order *raftcmdpb.CreateTransactionOrder) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger,
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: order},
					},
				},
			},
		},
	}
}

func executeNumscriptOrder(ledger string, execution *raftcmdpb.ExecuteNumscriptOrder) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: ledger,
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: execution},
		}},
	}}}
}

// revertTxOrder wraps a RevertTransactionOrder in an Order.
func revertTxOrder(ledger string, order *raftcmdpb.RevertTransactionOrder) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger,
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{RevertTransaction: order},
					},
				},
			},
		},
	}
}

// mirrorCreatedOrder wraps a MirrorIngest carrying a created-transaction entry.
func mirrorCreatedOrder(ledger, reference string) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger,
				Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{
					MirrorIngest: &raftcmdpb.MirrorIngestOrder{
						Entry: &raftcmdpb.MirrorLogEntry{
							Data: &raftcmdpb.MirrorLogEntry_CreatedTransaction{
								CreatedTransaction: &raftcmdpb.MirrorCreatedTransaction{Reference: reference},
							},
						},
					},
				},
			},
		},
	}
}

// seedAuditItem is a single order in a synthetic audit entry: the order to
// serialize, the log sequence it produced (0 → skipped/non-log-producing), and
// the log to persist at that sequence (nil → no log row).
type seedAuditItem struct {
	order  *raftcmdpb.Order
	logSeq uint64
	log    any
}

// seedAuditEntry describes one synthetic audit entry to write into the primary
// store. success=false stages a failed proposal (GetSuccess() == nil).
// Successful proposals carry their volume counts in the audit outcome.
type seedAuditEntry struct {
	seq     uint64
	success bool
	items   []seedAuditItem
}

// seedAuditData writes audit entries, items and logs into the primary store
// in a single committed batch.
func seedAuditData(t testing.TB, store *dal.Store, entries []seedAuditEntry) {
	t.Helper()

	batch := store.OpenWriteSession()

	for _, e := range entries {
		auditEntry := &auditpb.AuditEntry{Sequence: e.seq, OrderCount: uint32(len(e.items))}
		counts := map[string]map[testTouchedVolume]struct{}{}
		for _, item := range e.items {
			if fixture, ok := item.log.(*usageLogFixture); ok && item.logSeq != 0 {
				ledger := fixture.log.GetPayload().GetApply().GetLedgerName()
				if counts[ledger] == nil {
					counts[ledger] = map[testTouchedVolume]struct{}{}
				}
				for _, v := range fixture.volumes {
					counts[ledger][*v] = struct{}{}
				}
			}
		}
		if e.success {
			auditEntry.Outcome = &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{}}
		} else {
			auditEntry.Outcome = &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}}
		}

		if e.success {
			for ledger, cells := range counts {
				if len(cells) > 0 {
					auditEntry.GetSuccess().NewVolumeCounts = append(auditEntry.GetSuccess().NewVolumeCounts, &auditpb.NewVolumeCount{Ledger: ledger, Count: uint64(len(cells))})
				}
			}
		}
		require.NoError(t, batch.SetProto(usageColdAuditKey(e.seq), auditEntry))

		for idx, item := range e.items {
			raw, err := item.order.MarshalVT()
			require.NoError(t, err)

			auditItem := &auditpb.AuditItem{
				OrderIndex:      uint32(idx),
				SerializedOrder: raw,
				LogSequence:     item.logSeq,
			}
			require.NoError(t, batch.SetProto(usageColdAuditItemKey(e.seq, uint32(idx)), auditItem))

			if item.log != nil {
				var log *commonpb.Log
				switch value := item.log.(type) {
				case *commonpb.Log:
					log = value
				case *usageLogFixture:
					log = value.log
				default:
					t.Fatalf("unexpected fixture %T", value)
				}
				if log != nil {
					require.NoError(t, batch.SetProto(usageColdLogKey(item.logSeq), commonpb.LogWithoutSequence(log)))
				}
			}
		}
	}

	require.NoError(t, batch.Commit())
}

// newTestBuilder constructs a Builder wired to the two stores with the given
// batch size (uses a no-op logger).
func newTestBuilder(primary *dal.Store, usage *usagestore.Store, batchSize int) *Builder {
	return &Builder{
		pebbleStore: primary,
		usageStore:  usage,
		logger:      logging.NopZap(),
		batchSize:   batchSize,
	}
}

// TestResetIfRolledBack covers the rollback self-heal wired into boot()/tick():
// when the persisted usage cursor sits ahead of the audit head (the primary
// store was restored beneath it), the projection + cursor are wiped so the fold
// replays from 0. There is no checker backstop for the usagestore, so this is
// the only reconvergence path — worth pinning.
func TestResetIfRolledBack(t *testing.T) {
	t.Parallel()

	t.Run("cursor ahead of audit head wipes the projection and rewinds to 0", func(t *testing.T) {
		t.Parallel()

		_, usage := newUsageTestStores(t)
		b := &Builder{usageStore: usage, logger: logging.NopZap()}

		// Seed a projection + a non-zero progress cursor (commitBatch writes both).
		seed := newBatchState()
		require.NoError(t, seed.addCounter("l1", usagestore.CounterPosting, 42))
		require.NoError(t, b.commitBatch(seed, 7))
		b.lastProcessedAuditSeq.Store(7)

		got, err := usage.GetCounter("l1", usagestore.CounterPosting)
		require.NoError(t, err)
		require.Equal(t, uint64(42), got)

		// Audit head (3) sits BELOW the persisted cursor (7) — rollback.
		cursor, err := b.resetIfRolledBack(7, 3)
		require.NoError(t, err)
		assert.Equal(t, uint64(0), cursor, "must rewind to replay from 0")

		got, err = usage.GetCounter("l1", usagestore.CounterPosting)
		require.NoError(t, err)
		assert.Equal(t, uint64(0), got, "projection must be wiped")

		progress, err := usage.ReadProgress()
		require.NoError(t, err)
		assert.Equal(t, uint64(0), progress, "cursor must be cleared")

		assert.Equal(t, uint64(0), b.lastProcessedAuditSeq.Load(), "atomic hint must be rewound")
	})

	t.Run("cursor at or behind audit head is a no-op", func(t *testing.T) {
		t.Parallel()

		_, usage := newUsageTestStores(t)
		b := &Builder{usageStore: usage, logger: logging.NopZap()}

		seed := newBatchState()
		require.NoError(t, seed.addCounter("l1", usagestore.CounterPosting, 5))
		require.NoError(t, b.commitBatch(seed, 2))

		cursor, err := b.resetIfRolledBack(2, 9)
		require.NoError(t, err)
		assert.Equal(t, uint64(2), cursor, "cursor unchanged when at/behind the head")

		got, err := usage.GetCounter("l1", usagestore.CounterPosting)
		require.NoError(t, err)
		assert.Equal(t, uint64(5), got, "projection must be intact")
	})
}

func TestFlushIfDue(t *testing.T) {
	t.Parallel()

	base := time.Unix(1_700_000_000, 0)
	flushCalls := 0
	failFlush := true
	b := &Builder{
		lastFlushedAuditSeq: 5,
		lastFlushAt:         base,
		flushStore: func() error {
			flushCalls++
			if failFlush {
				return assert.AnError
			}

			return nil
		},
	}

	require.NoError(t, b.flushIfDue(base.Add(flushInterval), 5))
	assert.Zero(t, flushCalls, "time alone must not flush without cursor progress")

	require.NoError(t, b.flushIfDue(base.Add(flushInterval-time.Nanosecond), 6))
	assert.Zero(t, flushCalls, "progress before the interval must remain in the memtable")

	require.ErrorIs(t, b.flushIfDue(base.Add(flushInterval), 6), assert.AnError)
	assert.Equal(t, 1, flushCalls)
	assert.Equal(t, uint64(5), b.lastFlushedAuditSeq, "a failed flush must not advance the watermark")
	assert.Equal(t, base, b.lastFlushAt, "a failed flush must remain immediately eligible for retry")

	failFlush = false
	require.NoError(t, b.flushIfDue(base.Add(flushInterval), 6))
	assert.Equal(t, 2, flushCalls, "the failed flush must be retried")
	assert.Equal(t, uint64(6), b.lastFlushedAuditSeq)
	assert.Equal(t, base.Add(flushInterval), b.lastFlushAt)

	require.NoError(t, b.flushIfDue(base.Add(2*flushInterval), 6))
	assert.Equal(t, 2, flushCalls, "an unchanged cursor must not trigger periodic flushes")
}

func TestBootStopsCatchUpAfterFlushFailure(t *testing.T) {
	t.Parallel()

	primary, usage := newUsageTestStores(t)
	seedAuditData(t, primary, []seedAuditEntry{{seq: 1, success: false}})

	b := newTestBuilder(primary, usage, 1)
	base := time.Unix(1_700_000_000, 0)
	b.now = func() time.Time { return base }
	flushCalls := 0
	b.flushStore = func() error {
		flushCalls++

		return assert.AnError
	}

	require.NoError(t, b.boot(context.Background()), "boot logs catch-up errors and leaves retry to steady state")
	assert.Equal(t, 1, flushCalls)
	assert.Equal(t, uint64(1), b.LastProcessedAuditSequence(), "the committed batch remains visible")
	assert.Zero(t, b.lastFlushedAuditSeq, "a failed flush must not publish a durable watermark")
}

func TestTickReportsPeriodicFlushFailure(t *testing.T) {
	t.Parallel()

	primary, usage := newUsageTestStores(t)
	seedAuditData(t, primary, []seedAuditEntry{{seq: 1, success: false}})

	base := time.Unix(1_700_000_000, 0)
	b := newTestBuilder(primary, usage, 1)
	b.lastFlushAt = base
	b.now = func() time.Time { return base.Add(flushInterval) }
	b.flushStore = func() error { return assert.AnError }

	err := b.tick(context.Background())
	require.ErrorIs(t, err, assert.AnError)
	assert.ErrorContains(t, err, "flushing periodic usage progress at audit sequence 1")
	assert.Equal(t, uint64(1), b.LastProcessedAuditSequence())
	assert.Zero(t, b.lastFlushedAuditSeq, "a failed periodic flush must remain retryable")
}

func TestTickFlushesDueProgressBeforeDrainingLongBacklog(t *testing.T) {
	t.Parallel()

	primary, usage := newUsageTestStores(t)
	seedAuditData(t, primary, []seedAuditEntry{
		{seq: 1, success: false},
		{seq: 2, success: false},
		{seq: 3, success: false},
	})

	base := time.Unix(1_700_000_000, 0)
	b := newTestBuilder(primary, usage, 1)
	b.lastFlushAt = base
	b.now = func() time.Time { return base.Add(flushInterval + time.Nanosecond) }

	var attemptedSequences []uint64
	b.onAuditEntryAttempt = func(sequence uint64) {
		attemptedSequences = append(attemptedSequences, sequence)
	}
	var flushedAt []uint64
	b.flushStore = func() error {
		flushedAt = append(flushedAt, b.LastProcessedAuditSequence())

		return usage.Flush()
	}

	require.NoError(t, b.tick(context.Background()))
	assert.Equal(t, []uint64{1}, attemptedSequences,
		"a due steady-state pass must stop after its first committed batch")
	assert.Equal(t, []uint64{1}, flushedAt,
		"the committed prefix must be flushed before a later tick drains the backlog")
	assert.Equal(t, uint64(1), b.lastFlushedAuditSeq)
}

func TestBootFlushesEveryProgressingCatchUpSlice(t *testing.T) {
	t.Parallel()

	primary, usage := newUsageTestStores(t)
	entries := make([]seedAuditEntry, 2_001)
	for i := range entries {
		entries[i] = seedAuditEntry{seq: uint64(i + 1), success: false}
	}
	seedAuditData(t, primary, entries)

	b := newTestBuilder(primary, usage, 1)
	now := time.Unix(1_700_000_000, 0)
	b.now = func() time.Time {
		now = now.Add(catchUpBudget + time.Second)

		return now
	}

	var flushedAt []uint64
	b.flushStore = func() error {
		flushedAt = append(flushedAt, b.LastProcessedAuditSequence())

		return nil
	}

	require.NoError(t, b.boot(context.Background()))
	assert.Equal(t, []uint64{2_000, 2_001}, flushedAt,
		"each completed time-bounded catch-up slice must establish a durable watermark")
	assert.Equal(t, uint64(2_001), b.lastFlushedAuditSeq)
}

func TestBuilderRestartAtHeadThenProcessesOnlyTail(t *testing.T) {
	t.Parallel()

	primary, _ := newUsageTestStores(t)
	const ledger = "l1"

	makeEntry := func(seq, logSeq uint64) seedAuditEntry {
		return seedAuditEntry{
			seq:     seq,
			success: true,
			items: []seedAuditItem{{
				order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
					Postings: []*commonpb.Posting{usagePosting("world", "acc", "USD", seq)},
				}),
				logSeq: logSeq,
				log: createdTxLog(logSeq, ledger, nil,
					[]*commonpb.Posting{usagePosting("world", "acc", "USD", seq)},
					nil),
			}},
		}
	}

	seedAuditData(t, primary, []seedAuditEntry{makeEntry(1, 101), makeEntry(2, 102)})
	usageDir := t.TempDir()

	usage, err := usagestore.New(usageDir, logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	b := newTestBuilder(primary, usage, 200)
	require.NoError(t, b.boot(context.Background()))
	require.NoError(t, usage.Close())

	usage, err = usagestore.New(usageDir, logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	b = newTestBuilder(primary, usage, 200)
	flushCalls := 0
	b.flushStore = func() error {
		flushCalls++

		return usage.Flush()
	}
	require.NoError(t, b.boot(context.Background()))
	assert.Zero(t, flushCalls, "a restart already at the audit head must not replay or flush history")

	counter, err := usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), counter)
	require.NoError(t, usage.Close())

	seedAuditData(t, primary, []seedAuditEntry{makeEntry(3, 103)})
	usage, err = usagestore.New(usageDir, logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = usage.Close() })
	b = newTestBuilder(primary, usage, 200)
	require.NoError(t, b.boot(context.Background()))

	counter, err = usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), counter, "the second restart must fold only the one-entry tail")
	progress, err := usage.ReadProgress()
	require.NoError(t, err)
	assert.Equal(t, uint64(3), progress)
}

func TestUsageStoreAbruptStopReplaysOnlyUnflushedTail(t *testing.T) {
	const childDirEnv = "LEDGER_USAGESTORE_ABRUPT_STOP_DIR"
	if usageDir := os.Getenv(childDirEnv); usageDir != "" {
		usage, err := usagestore.New(usageDir, logging.NopZap(), usagestore.DefaultConfig())
		require.NoError(t, err)

		batch := usage.NewBatch()
		require.NoError(t, usage.PutCounter(batch, "l1", usagestore.CounterPosting, 4))
		require.NoError(t, usage.WriteProgress(batch, 2))
		require.NoError(t, batch.Commit())

		// Deliberately bypass deferred cleanup: this models SIGKILL after a
		// visible WAL-less commit but before the next periodic flush.
		os.Exit(0)
	}

	t.Parallel()

	primary, _ := newUsageTestStores(t)
	const ledger = "l1"
	seedAuditData(t, primary, []seedAuditEntry{
		{
			seq:     1,
			success: true,
			items: []seedAuditItem{{
				order:  createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{}),
				logSeq: 101,
				log: createdTxLog(101, ledger, nil,
					[]*commonpb.Posting{usagePosting("world", "acc", "USD", 1)}, nil),
			}},
		},
		{
			seq:     2,
			success: true,
			items: []seedAuditItem{{
				order:  createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{}),
				logSeq: 102,
				log: createdTxLog(102, ledger, nil, []*commonpb.Posting{
					usagePosting("world", "acc:1", "USD", 1),
					usagePosting("world", "acc:2", "USD", 1),
					usagePosting("world", "acc:3", "USD", 1),
				}, nil),
			}},
		},
	})

	usageDir := t.TempDir()
	usage, err := usagestore.New(usageDir, logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	batch := usage.NewBatch()
	require.NoError(t, usage.PutCounter(batch, ledger, usagestore.CounterPosting, 1))
	require.NoError(t, usage.WriteProgress(batch, 1))
	require.NoError(t, batch.Commit())
	require.NoError(t, usage.Flush())
	require.NoError(t, usage.Close())

	cmd := exec.Command(os.Args[0], "-test.run=^TestUsageStoreAbruptStopReplaysOnlyUnflushedTail$") // #nosec G702 -- The test re-executes the current test binary with a fixed test selector.
	cmd.Env = append(os.Environ(), childDirEnv+"="+usageDir)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "abrupt-stop subprocess failed: %s", output)

	usage, err = usagestore.New(usageDir, logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = usage.Close() })

	progress, err := usage.ReadProgress()
	require.NoError(t, err)
	assert.Equal(t, uint64(1), progress, "the unflushed cursor must roll back with its counters")
	counter, err := usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), counter)

	b := newTestBuilder(primary, usage, 200)
	attemptedSequences := make([]uint64, 0, 1)
	b.onAuditEntryAttempt = func(sequence uint64) {
		attemptedSequences = append(attemptedSequences, sequence)
	}
	require.NoError(t, b.boot(context.Background()))
	assert.Equal(t, []uint64{2}, attemptedSequences,
		"startup must attempt only the audit suffix after the durable cursor")
	progress, err = usage.ReadProgress()
	require.NoError(t, err)
	assert.Equal(t, uint64(2), progress)
	counter, err = usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	assert.Equal(t, uint64(4), counter,
		"startup must replay exactly the one lost three-posting tail entry")
}

// BenchmarkUsageBuilderCatchUp30SecondWindow measures the maximum healthy
// replay window established by the 30-second flush policy. The fixture models
// 100 successful audit entries per second across 100 ledgers, each carrying a
// two-posting transaction, for 30 seconds of audit history.
func BenchmarkUsageBuilderCatchUp30SecondWindow(b *testing.B) {
	const (
		entriesPerSecond = 100
		windowSeconds    = 30
		ledgerCount      = 100
	)

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meter := noop.NewMeterProvider().Meter("benchmark")

	primary, err := dal.NewStore(b.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(b, err)
	b.Cleanup(func() { _ = primary.Close() })

	usage, err := usagestore.New(b.TempDir(), logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(b, err)
	b.Cleanup(func() { _ = usage.Close() })

	entryCount := entriesPerSecond * windowSeconds
	entries := make([]seedAuditEntry, 0, entryCount)
	for i := 1; i <= entryCount; i++ {
		sequence := uint64(i)
		ledger := fmt.Sprintf("ledger-%03d", i%ledgerCount)
		logSequence := sequence + 10_000
		postings := []*commonpb.Posting{
			usagePosting("world", "account-a", "USD", 1),
			usagePosting("account-a", "account-b", "USD", 1),
		}
		entries = append(entries, seedAuditEntry{
			seq:     sequence,
			success: true,
			items: []seedAuditItem{{
				order:  createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{}),
				logSeq: logSequence,
				log:    createdTxLog(logSequence, ledger, nil, postings, nil),
			}},
		})
	}
	seedAuditData(b, primary, entries)

	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		require.NoError(b, usage.Reset())
		builder := newTestBuilder(primary, usage, 2_000)
		b.StartTimer()

		cursor, processErr := builder.processAuditEntries(context.Background(), 0, time.Time{})
		require.NoError(b, processErr)
		require.Equal(b, uint64(entryCount), cursor)
		require.NoError(b, usage.Flush())
	}

	b.ReportMetric(float64(entryCount*b.N)/b.Elapsed().Seconds(), "audit_entries/s")
}

// ---------------------------------------------------------------------------
// Table-driven end-to-end tests for the ingestion pipeline.
// ---------------------------------------------------------------------------

func TestProcessAuditEntries_Dispatch(t *testing.T) {
	t.Parallel()

	const ledger = "l1"

	ts := &commonpb.Timestamp{Data: 1234}

	type wantCounter struct {
		id    byte
		value uint64
	}

	type wantTemplate struct {
		name     string
		count    uint64
		lastUsed uint64
	}

	tests := []struct {
		name          string
		entries       []seedAuditEntry
		wantCursor    uint64
		wantCounters  []wantCounter
		zeroCounters  []byte // counters expected to be absent/zero
		wantTemplates []wantTemplate
	}{
		{
			// Case 1: single scripted CreateTransaction with a reference and one
			// new-kept volume — posting/reference/numscript/volume/template all fire.
			name: "single_create_transaction_scripted_with_reference",
			entries: []seedAuditEntry{{
				seq:     1,
				success: true,
				items: []seedAuditItem{{
					order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
						Reference:          "ref-1",
						Timestamp:          ts,
						NumscriptReference: &raftcmdpb.NumscriptReference{Name: "payout", Version: "latest"},
					}),
					logSeq: 10,
					log: createdTxLog(10, ledger, ts,
						[]*commonpb.Posting{usagePosting("world", "alice", "USD", 100)},
						[]*testTouchedVolume{touchedVolume("alice", "USD", "")}),
				}},
			}},
			wantCursor: 1,
			wantCounters: []wantCounter{
				{usagestore.CounterPosting, 1},
				{usagestore.CounterReference, 1},
				{usagestore.CounterNumscriptExecution, 1},
				{usagestore.CounterVolume, 1},
			},
			zeroCounters:  []byte{usagestore.CounterRevert},
			wantTemplates: []wantTemplate{{"payout", 1, 1234}},
		},
		{
			// Case 1b: a non-scripted create with no reference contributes only
			// posting + volume; no reference / numscript / template.
			name: "single_create_transaction_plain_no_reference",
			entries: []seedAuditEntry{{
				seq:     1,
				success: true,
				items: []seedAuditItem{{
					order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
						Postings: []*commonpb.Posting{usagePosting("world", "bob", "USD", 5)},
					}),
					logSeq: 10,
					log: createdTxLog(10, ledger, nil,
						[]*commonpb.Posting{usagePosting("world", "bob", "USD", 5)},
						[]*testTouchedVolume{touchedVolume("bob", "USD", "")}),
				}},
			}},
			wantCursor: 1,
			wantCounters: []wantCounter{
				{usagestore.CounterPosting, 1},
				{usagestore.CounterVolume, 1},
			},
			zeroCounters: []byte{usagestore.CounterReference, usagestore.CounterNumscriptExecution, usagestore.CounterRevert},
		},
		{
			// Case 2: RevertTransaction — revert counter + posting + the
			// reversal's volume remains persisted even when its balance reaches zero.
			name: "revert_transaction",
			entries: []seedAuditEntry{{
				seq: 1, success: true, items: []seedAuditItem{{
					order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{}), logSeq: 5,
					log: createdTxLog(5, ledger, nil, nil, []*testTouchedVolume{touchedVolume("alice", "USD", "")}),
				}},
			}, {
				seq:     2,
				success: true,
				items: []seedAuditItem{{
					order:  revertTxOrder(ledger, &raftcmdpb.RevertTransactionOrder{TransactionId: 7}),
					logSeq: 10,
					log: revertedTxLog(10, ledger, ts,
						[]*commonpb.Posting{usagePosting("alice", "world", "USD", 100)},
						nil),
				}},
			}},
			wantCursor: 2,
			wantCounters: []wantCounter{
				{usagestore.CounterRevert, 1},
				{usagestore.CounterPosting, 1},
				{usagestore.CounterVolume, 1},
			},
			// The previously persisted volume remains after the revert.
			zeroCounters: []byte{usagestore.CounterReference},
		},
		{
			// Case 3: MirrorIngest created-transaction — posting + reference +
			// volume, but NO numscript/template (client metadata doesn't cross
			// the mirror wire).
			name: "mirror_ingest_created_transaction",
			entries: []seedAuditEntry{{
				seq:     1,
				success: true,
				items: []seedAuditItem{{
					order:  mirrorCreatedOrder(ledger, "mirror-ref"),
					logSeq: 10,
					log: createdTxLog(10, ledger, ts,
						[]*commonpb.Posting{usagePosting("world", "carol", "USD", 3)},
						[]*testTouchedVolume{touchedVolume("carol", "USD", "")}),
				}},
			}},
			wantCursor: 1,
			wantCounters: []wantCounter{
				{usagestore.CounterPosting, 1},
				{usagestore.CounterReference, 1},
				{usagestore.CounterVolume, 1},
			},
			zeroCounters: []byte{usagestore.CounterNumscriptExecution, usagestore.CounterRevert},
		},
		{
			// Case 4: multi-order dedup within one audit entry — a shared
			// (account, asset) touched by three orders contributes to
			// CounterVolume exactly once (entryVolumeState dedup).
			name: "multi_order_shared_volume_dedup_within_entry",
			entries: []seedAuditEntry{{
				seq:     1,
				success: true,
				items: []seedAuditItem{
					{
						order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
							Postings: []*commonpb.Posting{usagePosting("world", "bank:main", "USD", 1)},
						}),
						logSeq: 10,
						log: createdTxLog(10, ledger, nil,
							[]*commonpb.Posting{usagePosting("world", "bank:main", "USD", 1)},
							[]*testTouchedVolume{touchedVolume("bank:main", "USD", "")}),
					},
					{
						order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
							Postings: []*commonpb.Posting{usagePosting("world", "bank:main", "USD", 2)},
						}),
						logSeq: 11,
						log: createdTxLog(11, ledger, nil,
							[]*commonpb.Posting{usagePosting("world", "bank:main", "USD", 2)},
							[]*testTouchedVolume{touchedVolume("bank:main", "USD", "")}),
					},
					{
						order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
							Postings: []*commonpb.Posting{usagePosting("world", "bank:main", "USD", 3)},
						}),
						logSeq: 12,
						log: createdTxLog(12, ledger, nil,
							[]*commonpb.Posting{usagePosting("world", "bank:main", "USD", 3)},
							[]*testTouchedVolume{touchedVolume("bank:main", "USD", "")}),
					},
				},
			}},
			wantCursor: 1,
			wantCounters: []wantCounter{
				// Postings are per-event: 3 orders → 3.
				{usagestore.CounterPosting, 3},
				// Volume is per-entry cardinality: shared tuple counts once.
				{usagestore.CounterVolume, 1},
			},
		},
		{
			// Case 5: color dedup within one audit entry (regression guard) —
			// two DISTINCT colors of the same (account, asset) each count
			// independently. Two new-kept color buckets → CounterVolume == 2.
			name: "distinct_colors_same_account_count_independently",
			entries: []seedAuditEntry{{
				seq:     1,
				success: true,
				items: []seedAuditItem{{
					order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
						Postings: []*commonpb.Posting{usagePosting("world", "vault", "USD", 1)},
					}),
					logSeq: 10,
					log: createdTxLog(10, ledger, nil,
						[]*commonpb.Posting{usagePosting("world", "vault", "USD", 1)},
						[]*testTouchedVolume{
							touchedVolume("vault", "USD", "red"),
							touchedVolume("vault", "USD", "blue"),
						}),
				}},
			}},
			wantCursor: 1,
			wantCounters: []wantCounter{
				{usagestore.CounterPosting, 1},
				// Both color cells remain persisted, including at zero balance.
				{usagestore.CounterVolume, 2},
			},
		},
		{
			// Case 6: failed proposal contributes nothing. A success entry
			// alongside it proves processing continues and the cursor still
			// advances past the failure.
			name: "failed_proposal_skipped",
			entries: []seedAuditEntry{
				{seq: 1, success: false},
				{
					seq:     2,
					success: true,
					items: []seedAuditItem{{
						order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
							Postings: []*commonpb.Posting{usagePosting("world", "dave", "USD", 9)},
						}),
						logSeq: 10,
						log: createdTxLog(10, ledger, nil,
							[]*commonpb.Posting{usagePosting("world", "dave", "USD", 9)},
							nil),
					}},
				},
			},
			wantCursor:   2,
			wantCounters: []wantCounter{{usagestore.CounterPosting, 1}},
		},
		{
			// Case 8: LogSequence == 0 item is skipped (no log-producing order).
			// The entry still advances the cursor but contributes no counters.
			name: "log_sequence_zero_item_skipped",
			entries: []seedAuditEntry{{
				seq:     1,
				success: true,
				items: []seedAuditItem{{
					order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
						Postings: []*commonpb.Posting{usagePosting("world", "eve", "USD", 1)},
					}),
					logSeq: 0, // idempotent replay / non-log-producing → skip
					log:    nil,
				}},
			}},
			wantCursor:   1,
			zeroCounters: []byte{usagestore.CounterPosting, usagestore.CounterVolume},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			primary, usage := newUsageTestStores(t)
			seedAuditData(t, primary, tc.entries)

			b := newTestBuilder(primary, usage, 200)

			cursor, err := b.processAuditEntries(context.Background(), 0, time.Time{})
			require.NoError(t, err)
			assert.Equal(t, tc.wantCursor, cursor, "cursor must advance to the last audit sequence")
			assert.Equal(t, tc.wantCursor, b.LastProcessedAuditSequence(), "atomic hint must mirror the cursor")

			for _, wc := range tc.wantCounters {
				got, err := usage.GetCounter(ledger, wc.id)
				require.NoError(t, err)
				assert.Equalf(t, wc.value, got, "counter %#x", wc.id)
			}

			for _, id := range tc.zeroCounters {
				got, err := usage.GetCounter(ledger, id)
				require.NoError(t, err)
				assert.Equalf(t, uint64(0), got, "counter %#x must be zero", id)
			}

			for _, wt := range tc.wantTemplates {
				got, err := usage.GetTemplateUsage(ledger, wt.name)
				require.NoError(t, err)
				require.NotNilf(t, got, "template %q must exist", wt.name)
				assert.Equalf(t, wt.count, got.GetCount(), "template %q count", wt.name)
				assert.Equalf(t, wt.lastUsed, got.GetLastUsed().GetData(), "template %q lastUsed", wt.name)
			}

			// The persisted progress cursor must match the returned cursor.
			progress, err := usage.ReadProgress()
			require.NoError(t, err)
			assert.Equal(t, tc.wantCursor, progress, "persisted progress must equal the cursor")
		})
	}
}

func TestProcessAuditEntries_MetadataOnlyNumscriptCounts(t *testing.T) {
	t.Parallel()
	const ledger = "l1"
	for _, tc := range []struct {
		name      string
		reference *raftcmdpb.NumscriptReference
	}{
		{name: "inline"},
		{name: "saved", reference: &raftcmdpb.NumscriptReference{Name: "payout", Version: "latest"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			primary, usage := newUsageTestStores(t)
			payload := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{
				AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{AccountMetadata: map[string]*commonpb.MetadataMap{
					"users:alice": {Values: map[string]*commonpb.MetadataValue{"tier": commonpb.NewStringValue("gold")}},
				}},
			}}
			log := &commonpb.Log{Sequence: 10, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
				Apply: &commonpb.ApplyLedgerLog{LedgerName: ledger, Log: &commonpb.LedgerLog{
					Id: 10, Date: &commonpb.Timestamp{Data: 1234}, Data: payload,
				}},
			}}}
			seedAuditData(t, primary, []seedAuditEntry{{
				seq: 1, success: true, items: []seedAuditItem{{
					order: executeNumscriptOrder(ledger, &raftcmdpb.ExecuteNumscriptOrder{
						Script: &commonpb.Script{Plain: "set_account_meta(...)"}, NumscriptReference: tc.reference,
					}),
					logSeq: 10,
					log:    log,
				}},
			}})
			b := newTestBuilder(primary, usage, 200)
			cursor, err := b.processAuditEntries(t.Context(), 0, time.Time{})
			require.NoError(t, err)
			require.Equal(t, uint64(1), cursor)
			count, err := usage.GetCounter(ledger, usagestore.CounterNumscriptExecution)
			require.NoError(t, err)
			require.Equal(t, uint64(1), count)
			for _, id := range []byte{usagestore.CounterPosting, usagestore.CounterReference, usagestore.CounterVolume} {
				count, err := usage.GetCounter(ledger, id)
				require.NoError(t, err)
				require.Zero(t, count)
			}
			if tc.reference != nil {
				usageEntry, err := usage.GetTemplateUsage(ledger, tc.reference.GetName())
				require.NoError(t, err)
				require.Equal(t, uint64(1), usageEntry.GetCount())
				require.Equal(t, uint64(1234), usageEntry.GetLastUsed().GetData())
			}
		})
	}
}

func TestProcessAuditEntries_ExecuteNumscriptReferenceCount(t *testing.T) {
	t.Parallel()
	const ledger = "l1"
	primary, usage := newUsageTestStores(t)
	seedAuditData(t, primary, []seedAuditEntry{{
		seq: 1, success: true, items: []seedAuditItem{{
			order: executeNumscriptOrder(ledger, &raftcmdpb.ExecuteNumscriptOrder{
				Script: &commonpb.Script{Plain: "send ..."}, Reference: "ref-1",
			}),
			logSeq: 10,
			log: createdTxLog(10, ledger, nil,
				[]*commonpb.Posting{usagePosting("world", "alice", "USD", 100)}, nil),
		}},
	}})
	b := newTestBuilder(primary, usage, 200)
	_, err := b.processAuditEntries(t.Context(), 0, time.Time{})
	require.NoError(t, err)
	count, err := usage.GetCounter(ledger, usagestore.CounterReference)
	require.NoError(t, err)
	require.Equal(t, uint64(1), count)
}

// TestProcessAuditEntries_SkippedCreateDoesNotCount guards the success gate:
// a CreateTransaction that produced an OrderSkipped log (no CreatedTransaction /
// RevertedTransaction payload) must contribute no reference / numscript /
// template counters even though the order carried them.
func TestProcessAuditEntries_SkippedCreateDoesNotCount(t *testing.T) {
	t.Parallel()

	const ledger = "l1"

	primary, usage := newUsageTestStores(t)

	// A log with no CreatedTransaction/RevertedTransaction payload models a
	// skipped order: readLog reports isCreatedTx == false.
	skippedLog := &commonpb.Log{
		Sequence: 10,
		Payload: &commonpb.LogPayload{
			Type: &commonpb.LogPayload_Apply{
				Apply: &commonpb.ApplyLedgerLog{
					LedgerName: ledger,
					Log:        &commonpb.LedgerLog{Id: 10},
				},
			},
		},
	}

	seedAuditData(t, primary, []seedAuditEntry{{
		seq:     1,
		success: true,
		items: []seedAuditItem{{
			order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
				Reference:          "ref-1",
				NumscriptReference: &raftcmdpb.NumscriptReference{Name: "payout", Version: "latest"},
			}),
			logSeq: 10,
			log:    skippedLog,
		}},
	}})

	b := newTestBuilder(primary, usage, 200)

	cursor, err := b.processAuditEntries(context.Background(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor)

	for _, id := range []byte{
		usagestore.CounterReference,
		usagestore.CounterNumscriptExecution,
		usagestore.CounterPosting,
		usagestore.CounterVolume,
	} {
		got, err := usage.GetCounter(ledger, id)
		require.NoError(t, err)
		assert.Equalf(t, uint64(0), got, "skipped create must not bump counter %#x", id)
	}

	tpl, err := usage.GetTemplateUsage(ledger, "payout")
	require.NoError(t, err)
	assert.Nil(t, tpl, "skipped create must not record template usage")
}

// TestProcessAuditEntries_BatchBoundaryAndCursorAdvance covers case 7: with
// batchSize=2 and three entries, all are processed across batches, the returned
// cursor equals the last sequence, and a second call from that cursor is a
// no-op (EOF).
func TestProcessAuditEntries_BatchBoundaryAndCursorAdvance(t *testing.T) {
	t.Parallel()

	const ledger = "l1"

	primary, usage := newUsageTestStores(t)

	var entries []seedAuditEntry
	for seq := uint64(1); seq <= 3; seq++ {
		logSeq := 10 + seq
		entries = append(entries, seedAuditEntry{
			seq:     seq,
			success: true,
			items: []seedAuditItem{{
				order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
					Postings: []*commonpb.Posting{usagePosting("world", "acc", "USD", seq)},
				}),
				logSeq: logSeq,
				log: createdTxLog(logSeq, ledger, nil,
					[]*commonpb.Posting{usagePosting("world", "acc", "USD", seq)},
					nil),
			}},
		})
	}

	seedAuditData(t, primary, entries)

	b := newTestBuilder(primary, usage, 2) // batchSize=2 → two commits (2 then 1)

	cursor, err := b.processAuditEntries(context.Background(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(3), cursor, "all three entries processed across batch boundaries")

	got, err := usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), got, "one posting per entry across both batches")

	// Persisted progress reflects the full drain.
	progress, err := usage.ReadProgress()
	require.NoError(t, err)
	assert.Equal(t, uint64(3), progress)

	// A second call from the advanced cursor is a no-op: nothing new to read,
	// clean EOF, cursor unchanged.
	cursor2, err := b.processAuditEntries(context.Background(), cursor, time.Time{})
	require.NoError(t, err)
	assert.Equal(t, uint64(3), cursor2, "re-running from the head is an idempotent no-op")

	got, err = usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), got, "no-op pass must not double-count")
}

func TestProcessAuditEntriesRetriesBatchAfterMissingLog(t *testing.T) {
	t.Parallel()
	const ledger = "ledger"
	primary, usage := newUsageTestStores(t)
	postings := []*commonpb.Posting{usagePosting("world", "account", "USD", 1)}
	order := createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{Postings: postings})

	seedAuditData(t, primary, []seedAuditEntry{{
		seq: 1, success: true,
		items: []seedAuditItem{
			{order: order, logSeq: 1, log: createdTxLog(1, ledger, nil, postings, nil)},
			{order: order, logSeq: 2},
		},
	}})
	builder := newTestBuilder(primary, usage, 2)
	cursor, err := builder.processAuditEntries(t.Context(), 0, time.Time{})
	require.ErrorContains(t, err, "missing log referenced by audit item at seq 2")
	require.Zero(t, cursor)
	progress, err := usage.ReadProgress()
	require.NoError(t, err)
	require.Zero(t, progress)
	count, err := usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	require.Zero(t, count)

	batch := primary.OpenWriteSession()
	log := createdTxLog(2, ledger, nil, postings, nil)
	require.NoError(t, batch.SetProto(usageColdLogKey(2), commonpb.LogWithoutSequence(log.log)))
	require.NoError(t, batch.Commit())

	cursor, err = builder.processAuditEntries(t.Context(), cursor, time.Time{})
	require.NoError(t, err)
	require.EqualValues(t, 1, cursor)
	progress, err = usage.ReadProgress()
	require.NoError(t, err)
	require.Equal(t, cursor, progress)
	count, err = usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
}

func TestProcessAuditEntriesRetriesLedgerDeletionAfterInvalidLog(t *testing.T) {
	t.Parallel()

	const ledger = "ledger"
	deletion := func(name string) *commonpb.Log {
		return &commonpb.Log{Payload: &commonpb.LogPayload{
			Type: &commonpb.LogPayload_DeleteLedger{DeleteLedger: &commonpb.DeletedLedgerLog{Name: name}},
		}}
	}
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger,
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedger{
				DeleteLedger: &raftcmdpb.DeleteLedgerOrder{},
			},
		},
	}}
	for _, tt := range []struct {
		name string
		log  *commonpb.Log
		err  string
	}{
		{name: "missing", err: "missing log referenced by audit item at seq 2"},
		{name: "wrong type", log: &commonpb.Log{}, err: "expected deletion of ledger"},
		{name: "wrong ledger", log: deletion("other"), err: "expected deletion of ledger"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			primary, usage := newUsageTestStores(t)
			postings := []*commonpb.Posting{usagePosting("world", "account", "USD", 1)}
			seedAuditData(t, primary, []seedAuditEntry{{
				seq: 1, success: true,
				items: []seedAuditItem{{
					order:  createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{Postings: postings}),
					logSeq: 1,
					log:    createdTxLog(1, ledger, nil, postings, nil),
				}},
			}})
			builder := newTestBuilder(primary, usage, 2)
			ctx := t.Context()
			cursor, err := builder.processAuditEntries(ctx, 0, time.Time{})
			require.NoError(t, err)
			require.EqualValues(t, 1, cursor)

			seedAuditData(t, primary, []seedAuditEntry{{
				seq: 2, success: true,
				items: []seedAuditItem{{order: order, logSeq: 2, log: tt.log}},
			}})
			cursor, err = builder.processAuditEntries(ctx, cursor, time.Time{})
			require.ErrorContains(t, err, tt.err)
			require.EqualValues(t, 1, cursor)
			progress, err := usage.ReadProgress()
			require.NoError(t, err)
			require.Equal(t, cursor, progress)
			count, err := usage.GetCounter(ledger, usagestore.CounterPosting)
			require.NoError(t, err)
			require.EqualValues(t, 1, count)

			batch := primary.OpenWriteSession()
			require.NoError(t, batch.SetProto(usageColdLogKey(2), deletion(ledger)))
			require.NoError(t, batch.Commit())
			cursor, err = builder.processAuditEntries(ctx, cursor, time.Time{})
			require.NoError(t, err)
			require.EqualValues(t, 2, cursor)
			progress, err = usage.ReadProgress()
			require.NoError(t, err)
			require.Equal(t, cursor, progress)
			count, err = usage.GetCounter(ledger, usagestore.CounterPosting)
			require.NoError(t, err)
			require.Zero(t, count)
		})
	}
}

func TestProcessAuditEntriesRetriesBatchAfterMissingAuditItem(t *testing.T) {
	t.Parallel()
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
	key := usageColdAuditItemKey(1, 1)
	handle, err := primary.NewReadHandle()
	require.NoError(t, err)
	item, err := dal.GetValue(handle, key)
	require.NoError(t, handle.Close())
	require.NoError(t, err)
	require.NotEmpty(t, item)
	batch := primary.OpenWriteSession()
	require.NoError(t, batch.DeleteKey(key))
	require.NoError(t, batch.Commit())

	builder := newTestBuilder(primary, usage, 2)
	cursor, err := builder.processAuditEntries(t.Context(), 0, time.Time{})
	require.ErrorContains(t, err, "expected 2, got 1")
	require.Zero(t, cursor)
	assertUsageProgress := func(wantCursor, wantPostings uint64) {
		t.Helper()
		progress, err := usage.ReadProgress()
		require.NoError(t, err)
		require.Equal(t, wantCursor, progress)
		postings, err := usage.GetCounter(ledger, usagestore.CounterPosting)
		require.NoError(t, err)
		require.EqualValues(t, wantPostings, postings)
	}
	assertUsageProgress(0, 0)

	batch = primary.OpenWriteSession()
	require.NoError(t, batch.SetBytes(key, item))
	require.NoError(t, batch.Commit())
	cursor, err = builder.processAuditEntries(t.Context(), cursor, time.Time{})
	require.NoError(t, err)
	require.EqualValues(t, 1, cursor)
	assertUsageProgress(1, 2)
}

// TestProcessAuditEntries_ResumeFromCursorSkipsProcessed verifies the cursor
// filter: starting from a non-zero cursor skips already-consumed entries and
// only folds the tail.
func TestProcessAuditEntries_ResumeFromCursorSkipsProcessed(t *testing.T) {
	t.Parallel()

	const ledger = "l1"

	primary, usage := newUsageTestStores(t)

	var entries []seedAuditEntry
	for seq := uint64(1); seq <= 3; seq++ {
		logSeq := 100 + seq
		entries = append(entries, seedAuditEntry{
			seq:     seq,
			success: true,
			items: []seedAuditItem{{
				order: createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{
					Postings: []*commonpb.Posting{usagePosting("world", "acc", "USD", seq)},
				}),
				logSeq: logSeq,
				log: createdTxLog(logSeq, ledger, nil,
					[]*commonpb.Posting{usagePosting("world", "acc", "USD", seq)},
					nil),
			}},
		})
	}

	seedAuditData(t, primary, entries)

	b := newTestBuilder(primary, usage, 200)

	// Resume from cursor=2: only entry seq 3 should be folded.
	cursor, err := b.processAuditEntries(context.Background(), 2, time.Time{})
	require.NoError(t, err)
	assert.Equal(t, uint64(3), cursor)

	got, err := usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), got, "only the single post-cursor entry must be folded")
}

func TestProcessAuditEntriesAcceptsUnsignedVolumeCount(t *testing.T) {
	t.Parallel()
	primary, usage := newUsageTestStores(t)
	batch := primary.OpenWriteSession()
	require.NoError(t, batch.SetProto(usageColdAuditKey(1), &auditpb.AuditEntry{Sequence: 1, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{NewVolumeCounts: []*auditpb.NewVolumeCount{{Ledger: "test", Count: 1 << 63}}}}}))
	require.NoError(t, batch.Commit())
	builder := newTestBuilder(primary, usage, 10)
	cursor, err := builder.processAuditEntries(t.Context(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor)
	count, err := usage.GetCounter("test", usagestore.CounterVolume)
	require.NoError(t, err)
	require.Equal(t, uint64(1<<63), count)
}

type usageAuditReadCounter struct {
	dal.PebbleReader

	auditKey []byte
	reads    int
}

func (c *usageAuditReadCounter) Get(key []byte) ([]byte, io.Closer, error) {
	if bytes.Equal(key, c.auditKey) {
		c.reads++
	}

	return c.PebbleReader.Get(key)
}

func TestProcessAuditEntriesReadsAuditOnceThroughItsCursor(t *testing.T) {
	t.Parallel()
	primary, usage := newUsageTestStores(t)
	const auditSeq, logCount = 1, 64
	const ledger = "ledger"
	auditKey := usageColdAuditKey(auditSeq)
	effects := &auditpb.AuditEffectsPreimage{}
	order, err := createTxOrder(ledger, &raftcmdpb.CreateTransactionOrder{}).MarshalVT()
	require.NoError(t, err)
	batch := primary.OpenWriteSession()
	for index := range uint32(logCount) {
		seq := uint64(index) + 1
		log := createdTxLog(seq, ledger, nil,
			[]*commonpb.Posting{usagePosting("world", "alice", "USD", 1)}, nil)
		stored := commonpb.LogWithoutSequence(log.log)
		require.NoError(t, batch.SetProtoDeterministic(usageColdLogKey(seq), stored))
		effects.Logs = append(effects.Logs, stored)
		require.NoError(t, batch.SetProto(usageColdAuditItemKey(auditSeq, index), &auditpb.AuditItem{
			OrderIndex: index, SerializedOrder: order, LogSequence: seq,
		}))
	}
	require.NoError(t, batch.SetProto(auditKey, &auditpb.AuditEntry{Sequence: auditSeq, OrderCount: logCount, Timestamp: &commonpb.Timestamp{}, Outcome: &auditpb.AuditEntry_Success{
		Success: &auditpb.AuditSuccess{MinLogSequence: 1, MaxLogSequence: logCount},
	},
		EffectsHash: auditpb.DigestEffects(effects),
	}))
	require.NoError(t, batch.Commit())

	handle, err := primary.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	reader := &usageAuditReadCounter{PebbleReader: handle, auditKey: auditKey}
	got, err := newTestBuilder(primary, usage, 1).processAuditEntriesFrom(t.Context(), reader, 0, time.Time{})
	require.NoError(t, err)
	require.EqualValues(t, auditSeq, got)
	count, err := usage.GetCounter(ledger, usagestore.CounterPosting)
	require.NoError(t, err)
	require.EqualValues(t, logCount, count)
	// The audit cursor supplies the header and transient volumes without point reads.
	require.Zero(t, reader.reads)
}
