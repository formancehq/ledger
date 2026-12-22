//go:build clickhouse

package events_test

import (
	"context"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	libtime "github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// openTestClickHouseConn opens a ClickHouse connection with the required settings
// for querying the structured JSON column.
func openTestClickHouseConn(t *testing.T, dsn string) clickhouse.Conn {
	t.Helper()

	opts, err := clickhouse.ParseDSN(dsn)
	require.NoError(t, err)

	if opts.Settings == nil {
		opts.Settings = make(clickhouse.Settings)
	}

	opts.Settings["allow_experimental_json_type"] = true
	opts.Settings["allow_experimental_variant_type"] = true
	opts.Settings["output_format_json_quote_64bit_integers"] = false

	conn, err := clickhouse.Open(opts)
	require.NoError(t, err)

	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

// queryClickHouseEvents queries all rows from the given ClickHouse table.
// The JSON column is read as a string via toJSONString().
func queryClickHouseEvents(t *testing.T, dsn, table string) []struct {
	LogSequence uint64
	Type        string
	Ledger      string
	Date        time.Time
	Data        string
} {
	t.Helper()

	ctx := context.Background()

	conn := openTestClickHouseConn(t, dsn)

	rows, err := conn.Query(ctx, fmt.Sprintf(
		"SELECT log_sequence, type, ledger, date, toJSONString(data) FROM %s ORDER BY log_sequence", table))
	require.NoError(t, err)

	defer func() { _ = rows.Close() }()

	var results []struct {
		LogSequence uint64
		Type        string
		Ledger      string
		Date        time.Time
		Data        string
	}

	for rows.Next() {
		var row struct {
			LogSequence uint64
			Type        string
			Ledger      string
			Date        time.Time
			Data        string
		}
		require.NoError(t, rows.Scan(&row.LogSequence, &row.Type, &row.Ledger, &row.Date, &row.Data))
		results = append(results, row)
	}

	require.NoError(t, rows.Err())

	return results
}

func TestClickHouseSinkIntegration_PublishAndConsume(t *testing.T) {
	t.Parallel()

	dsn := sharedClickHouseDSN
	table := uniqueTopic("ledger_events")

	store := newTestStore(t)
	proposer := &directProposer{store: store}
	logger := logging.Testing()

	registerLedger(t, store, "orders")

	now := libtime.Now()

	appendTestLogs(t, store,
		&commonpb.Log{
			Sequence: 1,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_CreateLedger{
					CreateLedger: &commonpb.CreatedLedgerLog{
						Name: "orders", CreatedAt: commonpb.NewTimestamp(now),
					},
				},
			},
		},
		&commonpb.Log{
			Sequence: 2,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						LedgerName: "orders",
						Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: commonpb.NewTransaction().
										WithPostings(commonpb.NewPosting("world", "bank", "USD", big.NewInt(1000))).
										WithID(1).WithTimestamp(now),
									AccountMetadata: map[string]*commonpb.MetadataMap{
										"users:001": {Values: map[string]*commonpb.MetadataValue{
											"name": commonpb.NewStringValue("Alice"),
										}},
									},
								},
							},
						}).WithID(1).WithDate(now),
					},
				},
			},
		},
	)

	sink, err := events.NewClickHouseSink(context.Background(), events.ClickHouseSinkConfig{
		DSN:   dsn,
		Table: table,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	cfg := events.DefaultEmitterConfig()
	cfg.BatchSize = 10
	emitter := events.NewEmitter(store, sink, "ch-sink", proposer, newPlanBuilder(t, store), logger, cfg, nil)
	emitter.Start()
	defer emitter.Stop()

	require.Eventually(t, func() bool {
		cursor, err := query.ReadSinkCursor(store, "ch-sink")

		return err == nil && cursor >= 2
	}, 10*time.Second, 10*time.Millisecond, "emitter should process all logs")

	emitter.Stop()
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handle.Close()) })
	statuses, err := query.BuildSinkStatuses(handle, []*commonpb.SinkConfig{{Name: "ch-sink"}})
	require.NoError(t, err)
	require.Len(t, statuses, 1)
	require.Equal(t, uint64(2), statuses[0].GetCursor())
	require.Nil(t, statuses[0].GetError(), "successful delivery must clear any publish error")

	rows := queryClickHouseAuditEvents(t, dsn, table)
	require.Len(t, rows, 2)
	requireAuditJSON(t, []byte(rows[0]), 1, "orders")
	requireAuditJSON(t, []byte(rows[1]), 2, "orders")
	require.Contains(t, rows[1], "Alice")
	require.Contains(t, rows[1], "users:001")
	require.Contains(t, rows[1], "postings")
}

func TestClickHouseSinkIntegration_QueriesAuditEnvelope(t *testing.T) {
	t.Parallel()

	dsn := sharedClickHouseDSN
	table := uniqueTopic("ledger_events_typed")

	store := newTestStore(t)
	proposer := &directProposer{store: store}
	logger := logging.Testing()

	registerLedger(t, store, "analytics")

	now := libtime.Now()

	appendTestLogs(t, store,
		&commonpb.Log{
			Sequence: 1,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_CreateLedger{
					CreateLedger: &commonpb.CreatedLedgerLog{
						Name: "analytics", CreatedAt: commonpb.NewTimestamp(now),
					},
				},
			},
		},
		&commonpb.Log{
			Sequence: 2,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						LedgerName: "analytics",
						Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: commonpb.NewTransaction().
										WithPostings(commonpb.NewPosting("world", "merchant", "EUR", big.NewInt(4200))).
										WithID(1).WithTimestamp(now),
								},
							},
						}).WithID(1).WithDate(now),
					},
				},
			},
		},
	)

	sink, err := events.NewClickHouseSink(context.Background(), events.ClickHouseSinkConfig{
		DSN:   dsn,
		Table: table,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	cfg := events.DefaultEmitterConfig()
	cfg.BatchSize = 10
	emitter := events.NewEmitter(store, sink, "typed-sub", proposer, newPlanBuilder(t, store), logger, cfg, nil)
	emitter.Start()

	require.Eventually(t, func() bool {
		cursor, err := query.ReadSinkCursor(store, "typed-sub")

		return err == nil && cursor >= 2
	}, 10*time.Second, 10*time.Millisecond, "emitter should process logs")

	emitter.Stop()

	ctx := context.Background()
	conn := openTestClickHouseConn(t, dsn)

	var ledgerName string
	row := conn.QueryRow(ctx, fmt.Sprintf(
		"SELECT JSONExtractString(data, 'logs', 1, 'payload', 'createLedger', 'name') FROM %s WHERE audit_sequence = 1", table))
	require.NoError(t, row.Scan(&ledgerName))
	require.Equal(t, "analytics", ledgerName)
	rows := queryClickHouseAuditEvents(t, dsn, table)
	require.Len(t, rows, 2)
	requireAuditJSON(t, []byte(rows[1]), 2, "analytics")
	require.Contains(t, rows[1], "merchant")
	require.Contains(t, rows[1], "EUR")
}

// dedupedRowCount returns the row count of the table as seen through
// ReplacingMergeTree deduplication. FINAL is required because dedup happens on
// background merges, not at insert time.
func dedupedRowCount(t *testing.T, dsn, table string) uint64 {
	t.Helper()

	conn := openTestClickHouseConn(t, dsn)

	var count uint64
	require.NoError(t, conn.QueryRow(context.Background(),
		fmt.Sprintf("SELECT count() FROM %s FINAL", table)).Scan(&count))

	return count
}

func TestClickHouseSinkIntegration_RedeliveryIsIdempotent(t *testing.T) {
	t.Parallel()

	dsn := sharedClickHouseDSN
	table := uniqueTopic("ledger_events_dedup")

	now := libtime.Now()

	// A batch the emitter re-delivers verbatim when it crashes after the
	// ClickHouse insert but before the Raft cursor advance (delivery is
	// at-least-once). The redelivered rows are byte-identical.
	batch := []*eventspb.Event{
		{
			Type:        commonpb.EventType_CREATED_LEDGER,
			Ledger:      "orders",
			LogSequence: 1,
			Date:        commonpb.NewTimestamp(now),
			Log: &commonpb.Log{
				Sequence: 1,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_CreateLedger{
						CreateLedger: &commonpb.CreatedLedgerLog{Name: "orders"},
					},
				},
			},
		},
		{
			Type:        commonpb.EventType_COMMITTED_TRANSACTION,
			Ledger:      "orders",
			LogSequence: 2,
			Date:        commonpb.NewTimestamp(now),
			Log:         &commonpb.Log{Sequence: 2, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_DeleteLedger{DeleteLedger: &commonpb.DeletedLedgerLog{Name: "orders"}}}},
		},
	}

	sink, err := events.NewClickHouseSink(context.Background(), events.ClickHouseSinkConfig{
		DSN:   dsn,
		Table: table,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	ctx := context.Background()

	require.NoError(t, sink.Publish(ctx, testAuditEvents(batch...)))
	require.Equal(t, uint64(len(batch)), dedupedRowCount(t, dsn, table))

	// Re-delivering the identical batch must not grow the deduplicated table.
	require.NoError(t, sink.Publish(ctx, testAuditEvents(batch...)))
	require.Equal(t, uint64(len(batch)), dedupedRowCount(t, dsn, table))
}

func TestClickHouseSinkIntegration_AutoCreateTable(t *testing.T) {
	t.Parallel()

	dsn := sharedClickHouseDSN
	table := uniqueTopic("auto_created_table")

	sink, err := events.NewClickHouseSink(context.Background(), events.ClickHouseSinkConfig{
		DSN:   dsn,
		Table: table,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	// Verify the table exists and is empty
	rows := queryClickHouseAuditEvents(t, dsn, table)
	require.Empty(t, rows)
}

func queryClickHouseAuditEvents(t *testing.T, dsn, table string) []string {
	t.Helper()
	conn := openTestClickHouseConn(t, dsn)
	rows, err := conn.Query(t.Context(), "SELECT data FROM "+table+" ORDER BY audit_sequence")
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var result []string
	for rows.Next() {
		var data string
		require.NoError(t, rows.Scan(&data))
		result = append(result, data)
	}
	require.NoError(t, rows.Err())

	return result
}
