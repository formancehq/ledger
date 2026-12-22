//go:build clickhouse

package events

import (
	"context"
	"fmt"
	"maps"
	"net/url"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
)

func init() {
	registerSinkFactory("clickhouse", func(ctx context.Context, sc *commonpb.SinkConfig, _ Format) (Sink, error) {
		s := sc.GetType().(*commonpb.SinkConfig_Clickhouse)

		return NewClickHouseSink(ctx, ClickHouseSinkConfig{
			DSN:   s.Clickhouse.GetDsn(),
			Table: s.Clickhouse.GetTable(),
		})
	})
}

const defaultClickHouseTable = "ledger_audit_events"

// ClickHouseCreateTableDDL stores one audit envelope per row. ReplacingMergeTree
// collapses rows re-delivered at the same audit sequence.
func ClickHouseCreateTableDDL(table string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
    audit_sequence UInt64,
    date           DateTime64(6, 'UTC'),
    data           String
) ENGINE = ReplacingMergeTree()
ORDER BY audit_sequence`, table)
}

// clickhouseRequiredSettings are connection-level settings required for the
// structured JSON column, following the ledger v2 reference implementation.
// Uses "allow_experimental_*" names for ClickHouse 24.x compatibility;
// ClickHouse 25.x+ accepts both the experimental and non-experimental names.
var clickhouseRequiredSettings = clickhouse.Settings{
	"date_time_input_format":                  "best_effort",
	"allow_experimental_json_type":            true,
	"allow_experimental_variant_type":         true,
	"output_format_json_quote_64bit_integers": false,
}

// ClickHouseSinkConfig holds configuration for the ClickHouse sink.
type ClickHouseSinkConfig struct {
	DSN   string
	Table string
}

// ClickHouseSink persists complete audit envelopes as exact JSON strings.
// The byte representation preserves posting amounts beyond UInt64 and Float64.
type ClickHouseSink struct {
	errors sinkErrorSanitizer
	conn   driver.Conn
	table  string
}

// NewClickHouseSink creates a new ClickHouse sink, connects, and auto-creates
// the target table with a structured JSON column.
func NewClickHouseSink(ctx context.Context, cfg ClickHouseSinkConfig) (_ *ClickHouseSink, retErr error) {
	connectionURLs := []string{cfg.DSN}
	if parsed, err := url.Parse(cfg.DSN); err == nil {
		// The driver embeds decoded proxy parse errors as text, losing their URL
		// error type. Register the nested URL even when that URL is malformed.
		// url.ParseQuery silently drops pairs with malformed percent escapes, so
		// also register the raw values to catch credential leaks when decoding fails.
		connectionURLs = append(connectionURLs, rawQueryValues(parsed.RawQuery, "http_proxy")...)
		connectionURLs = append(connectionURLs, parsed.Query()["http_proxy"]...)
	}
	sanitizer := newSinkErrorSanitizer(connectionURLs)
	defer sanitizer.sanitizeReturned(&retErr)
	opts, err := clickhouse.ParseDSN(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("parsing ClickHouse DSN: %w", err)
	}

	// Merge required settings (don't override user-provided DSN settings)
	if opts.Settings == nil {
		opts.Settings = make(clickhouse.Settings)
	}

	maps.Copy(opts.Settings, clickhouseRequiredSettings)

	conn, err := clickhouse.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("opening ClickHouse connection: %w", err)
	}

	sink, err := initializeClickHouseSink(ctx, conn, cfg.Table)
	if err != nil {
		return nil, err
	}
	sink.errors = sanitizer

	return sink, nil
}

// initializeClickHouseSink completes the fallible initialization steps after
// clickhouse.Open. It owns conn until success so constructor retries cannot
// leak connections when Ping or table creation fails.
func initializeClickHouseSink(ctx context.Context, conn driver.Conn, configuredTable string) (*ClickHouseSink, error) {
	success := false
	defer func() {
		if !success {
			_ = conn.Close()
		}
	}()

	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("pinging ClickHouse: %w", err)
	}

	table := configuredTable
	if table == "" {
		table = defaultClickHouseTable
	}

	if err := conn.Exec(ctx, ClickHouseCreateTableDDL(table)); err != nil {
		return nil, fmt.Errorf("creating ClickHouse table %s: %w", table, err)
	}

	success = true

	return &ClickHouseSink{
		conn:  conn,
		table: table,
	}, nil
}

func (s *ClickHouseSink) Publish(ctx context.Context, events []*eventspb.AuditEvent) (retErr error) {
	defer s.errors.sanitizeReturned(&retErr)
	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO "+s.table)
	if err != nil {
		return fmt.Errorf("preparing ClickHouse batch: %w", err)
	}

	for _, event := range events {
		data, err := serializeAuditEvent(event, FormatJSON)
		if err != nil {
			return fmt.Errorf("serializing event seq=%d: %w", event.GetAudit().GetSequence(), err)
		}

		eventDate := event.GetAudit().GetTimestamp().AsTime().Time

		if err := batch.Append(
			event.GetAudit().GetSequence(),
			eventDate,
			string(data),
		); err != nil {
			return fmt.Errorf("appending event seq=%d to batch: %w", event.GetAudit().GetSequence(), err)
		}
	}

	if err := batch.Send(); err != nil {
		return fmt.Errorf("sending ClickHouse batch: %w", err)
	}

	return nil
}

func (s *ClickHouseSink) Close() (retErr error) {
	defer s.errors.sanitizeReturned(&retErr)

	return s.conn.Close()
}
