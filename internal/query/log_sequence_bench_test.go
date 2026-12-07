package query_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// BenchmarkReadLogsBySequenceSparse records the cost of a late or absent match.
// A two-row page currently visits the full native history in that case.
func BenchmarkReadLogsBySequenceSparse(b *testing.B) {
	for _, count := range []int{1000, 10000} {
		b.Run(fmt.Sprintf("logs=%d", count), func(b *testing.B) {
			logger := logging.FromContext(logging.TestingContext())
			store, err := dal.NewStore(b.TempDir(), logger, noop.NewMeterProvider().Meter("benchmark"), dal.DefaultConfig())
			require.NoError(b, err)
			b.Cleanup(func() { _ = store.Close() })
			logs := make([]*commonpb.Log, count)
			for i := range logs {
				logs[i] = &commonpb.Log{Sequence: uint64(i + 1)}
			}
			batch := store.OpenWriteSession()
			require.NoError(b, state.AppendLogs(batch, logs))
			require.NoError(b, state.SetAppliedIndex(batch, uint64(count)))
			require.NoError(b, batch.Commit())
			filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Ledger{Ledger: &commonpb.LedgerCondition{Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: "absent"}}}}}
			b.ResetTimer()
			for range b.N {
				handle, err := store.NewReadHandle()
				if err != nil {
					b.Fatal(err)
				}
				cur, err := query.ReadLogsBySequence(context.Background(), handle, "", 0, 2, false, filter)
				if err != nil {
					b.Fatal(err)
				}
				_, err = cur.Next()
				if !errors.Is(err, io.EOF) {
					b.Fatalf("want EOF, got %v", err)
				}
				if err := cur.Close(); err != nil {
					b.Fatal(err)
				}
				if err := handle.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
