package admission

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

type preparationMetrics struct {
	stageDuration metric.Float64Histogram
	journalReads  metric.Int64Histogram
	journalSize   metric.Int64Histogram
}

func newPreparationMetrics(m metric.Meter) (preparationMetrics, error) {
	var metrics preparationMetrics
	var err error
	metrics.stageDuration, err = m.Float64Histogram("admission.preparation.stage.duration",
		metric.WithDescription("Elapsed time accumulated in each stage of ordered preparation (one in 32 batches)"),
		metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(phaseBucketBoundaries...))
	if err != nil {
		return metrics, fmt.Errorf("creating preparation stage duration histogram: %w", err)
	}
	metrics.journalReads, err = m.Int64Histogram("admission.preparation.journal.reads",
		metric.WithDescription("Number of recorded reads per sampled batch"), metric.WithUnit("{read}"))
	if err != nil {
		return metrics, fmt.Errorf("creating preparation journal reads histogram: %w", err)
	}
	metrics.journalSize, err = m.Int64Histogram("admission.preparation.journal.size",
		metric.WithDescription("Encoded operation journal bytes per sampled serialization"), metric.WithUnit("By"),
		metric.WithExplicitBucketBoundaries(0, 256, 512, 1024, 2048, 4096, 8192, 16384, 65536, 262144))
	if err != nil {
		return metrics, fmt.Errorf("creating preparation journal size histogram: %w", err)
	}

	return metrics, nil
}

type preparationMeasurements struct {
	conversion       time.Duration
	coverage         time.Duration
	prediction       time.Duration
	compilation      time.Duration
	ledger           time.Duration
	ledgerStorage    time.Duration
	catalogAndSystem time.Duration
	snapshot         time.Duration
}

func (p *preparationMeasurements) start() time.Time {
	if p == nil {
		return time.Time{}
	}

	return time.Now()
}

func (m preparationMetrics) record(ctx context.Context, p *preparationMeasurements, orders []*raftcmdpb.Order) {
	for _, stage := range []struct {
		name    string
		elapsed time.Duration
	}{
		{"request_conversion", p.conversion},
		{"coverage_declaration", p.coverage},
		{"compilation", p.compilation},
		{"ledger_prerequisites", p.ledger},
		{"ledger_storage_read", p.ledgerStorage},
		{"catalog_and_system", p.catalogAndSystem},
		{"execution_prediction", p.prediction},
		{"snapshot_open", p.snapshot},
	} {
		m.stageDuration.Record(ctx, stage.elapsed.Seconds(), metric.WithAttributes(attribute.String("stage", stage.name)))
	}

	var reads int
	for _, order := range orders {
		reads += len(order.GetTechnical().GetPreparationReadJournal().GetReads())
	}
	m.journalReads.Record(ctx, int64(reads))
}

func (m preparationMetrics) recordJournalSize(ctx context.Context, orders []*raftcmdpb.Order) {
	var size int
	for _, order := range orders {
		size += order.GetTechnical().GetJournal().SizeVT()
	}
	m.journalSize.Record(ctx, int64(size))
}
