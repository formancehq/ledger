package store

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/auditindexer"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestOfflineAuditRebuildSurvivesReopen(t *testing.T) {
	t.Parallel()
	for _, selection := range []string{"empty registry", "idempotency key registered"} {
		t.Run(selection, func(t *testing.T) {
			t.Parallel()
			logger := logging.NopZap()
			data := t.TempDir()
			primary, err := dal.NewStore(data, logger, noop.Meter{}, dal.DefaultConfig())
			require.NoError(t, err)
			batch := primary.OpenWriteSession()
			require.NoError(t, batch.SetProto(dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(1).Build(), &auditpb.AuditEntry{
				Sequence: 1, Timestamp: &commonpb.Timestamp{Data: 42}, Idempotency: &commonpb.Idempotency{Key: "operator/create"},
			}))
			require.NoError(t, state.SetAppliedIndex(batch, 12))
			if selection == "idempotency key registered" {
				id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY)
				_, err := attributes.New().Index.Set(batch, indexes.KeyFor("", id).Bytes(), &commonpb.Index{
					Id: id, CreatedAt: &commonpb.Timestamp{Data: 43}, ForwardEncodingVersion: 1,
				})
				require.NoError(t, err)
			}
			require.NoError(t, batch.Commit())
			require.NoError(t, primary.Flush())
			peerPath := filepath.Join(data, "read-indexes")
			peer, err := readstore.New(peerPath, logger, readstore.DefaultConfig())
			require.NoError(t, err)
			worker := auditindexer.New(auditindexer.Config{}, primary, peer, logger, noop.Meter{})
			_, err = worker.ProcessOnce(t.Context())
			require.NoError(t, err)
			require.NoError(t, peer.DB().Flush())
			require.NoError(t, peer.Close())
			require.NoError(t, primary.Close())
			cmd := NewRebuildAuditIndexCommand()
			cmd.SetArgs([]string{"--data-dir", data})
			require.NoError(t, cmd.ExecuteContext(t.Context()))
			reopened, err := readstore.New(peerPath, logger, readstore.DefaultConfig())
			require.NoError(t, err)
			defer func() { require.NoError(t, reopened.Close()) }()
			seqs, err := reopened.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "operator/create")
			require.NoError(t, err)
			if selection == "idempotency key registered" {
				require.Equal(t, []uint64{1}, seqs, "offline success must persist historical rows")
			} else {
				require.Empty(t, seqs)
			}
			certificate, err := reopened.ReadAuditRaftProgress()
			require.NoError(t, err)
			require.Equal(t, uint64(12), certificate)
		})
	}
}
