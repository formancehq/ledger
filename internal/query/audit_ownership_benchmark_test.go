package query

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// BenchmarkAuditOwnershipPages measures the real compiler, peer scans and
// primary page materialization for a complete traversal of two ownership
// prefixes. It excludes RPC overhead and individual GetAuditEntry body fetches.
func BenchmarkAuditOwnershipPages(b *testing.B) {
	for _, count := range []uint64{1000, 10000} {
		b.Run(fmt.Sprintf("candidates=%d", count), func(b *testing.B) {
			logger := logging.NopZap()
			primary, err := dal.NewStore(b.TempDir(), logger, noop.Meter{}, dal.DefaultConfig())
			require.NoError(b, err)
			defer func() { require.NoError(b, primary.Close()) }()
			peer, err := readstore.New(b.TempDir(), logger, readstore.DefaultConfig())
			require.NoError(b, err)
			defer func() { require.NoError(b, peer.Close()) }()
			prefixes := []string{"ledger-operator/index/uid/", "operator-ledger-create:uid:"}
			pb, ib := primary.OpenWriteSession(), peer.NewBatch()
			for seq := uint64(1); seq <= count; seq++ {
				key := fmt.Sprintf("%s%d", prefixes[seq%2], seq)
				require.NoError(b, pb.SetProto(dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(seq).Build(), &auditpb.AuditEntry{Sequence: seq, Idempotency: &commonpb.Idempotency{Key: key}}))
				require.NoError(b, ib.SetBytes(readstore.AuditIndexStringKey(dal.NewKeyBuilder(), readstore.AuditFieldIdempotencyKey, key, seq), nil))
			}
			require.NoError(b, pb.Commit())
			require.NoError(b, ib.Commit())
			handle, err := primary.NewReadHandle()
			require.NoError(b, err)
			defer func() { require.NoError(b, handle.Close()) }()
			var leaves []*commonpb.QueryFilter
			for _, prefix := range prefixes {
				leaves = append(leaves, &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
					Field: commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY, Condition: &commonpb.AuditCondition_StringPrefix{StringPrefix: prefix},
				}}})
			}
			filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{Filters: leaves}}}
			b.ReportAllocs()
			for b.Loop() {
				var after uint64
				for after < count {
					candidates, lo, hi, narrowed, err := CompileAuditFilter(peer, filter)
					require.NoError(b, err)
					page, err := ReadAuditEntriesPage(b.Context(), handle, candidates, narrowed, lo, hi, after, false, 1000)
					require.NoError(b, err)
					entries, err := cursor.Collect(page)
					require.NoError(b, err)
					require.NotEmpty(b, entries)
					after = entries[len(entries)-1].GetSequence()
				}
			}
		})
	}
}
