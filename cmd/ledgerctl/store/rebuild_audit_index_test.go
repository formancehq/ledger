package store

import (
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/auditindexer"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestOfflineAuditRebuildSurvivesReopen(t *testing.T) {
	t.Parallel()
	for _, selection := range []string{"", "timestamp"} {
		t.Run(selection, func(t *testing.T) {
			logger := logging.NopZap()
			data := t.TempDir()
			primary, err := dal.NewStore(data, logger, noop.Meter{}, dal.DefaultConfig())
			require.NoError(t, err)
			batch := primary.OpenWriteSession()
			require.NoError(t, batch.SetProto(dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(1).Build(), &auditpb.AuditEntry{
				Sequence: 1, Timestamp: &commonpb.Timestamp{Data: 42}, Idempotency: &commonpb.Idempotency{Key: "operator/create"},
			}))
			require.NoError(t, state.SetAppliedIndex(batch, 12))
			require.NoError(t, batch.Commit())
			require.NoError(t, primary.Flush())
			peerPath := filepath.Join(data, "read-indexes")
			peer, err := readstore.New(peerPath, logger, readstore.DefaultConfig())
			require.NoError(t, err)
			worker := auditindexer.New(auditindexer.Config{DisabledFields: readstore.AuditFieldBit(readstore.AuditFieldIdempotencyKey)}, primary, peer, logger, noop.Meter{})
			_, err = worker.ProcessOnce(t.Context())
			require.NoError(t, err)
			require.NoError(t, peer.DB().Flush())
			require.NoError(t, peer.Close())
			require.NoError(t, primary.Close())
			cmd := NewRebuildAuditIndexCommand()
			args := []string{"--data-dir", data}
			var expectedMask byte
			if selection != "" {
				args = append(args, "--disable-audit-index-fields", selection)
				expectedMask = readstore.AuditFieldBit(readstore.AuditFieldTimestamp)
			}
			cmd.SetArgs(args)
			require.NoError(t, cmd.ExecuteContext(t.Context()))
			reopened, err := readstore.New(peerPath, logger, readstore.DefaultConfig())
			require.NoError(t, err)
			defer func() { require.NoError(t, reopened.Close()) }()
			mask, err := reopened.ReadAuditDisabledFields()
			require.NoError(t, err)
			require.Equal(t, expectedMask, mask)
			seqs, err := reopened.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "operator/create")
			require.NoError(t, err)
			require.Equal(t, []uint64{1}, seqs, "offline success must persist historical rows")
			certificate, err := reopened.ReadAuditRaftProgress()
			require.NoError(t, err)
			require.Equal(t, uint64(12), certificate)
		})
	}
}

func TestOfflineAuditRebuildRejectsInvalidRawFieldSelection(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"timestamp\nidempotency_key", ""} {
		cmd := NewRebuildAuditIndexCommand()
		cmd.SetArgs([]string{"--data-dir", t.TempDir(), "--disable-audit-index-fields=" + value})
		require.ErrorContains(t, cmd.ExecuteContext(t.Context()), "unknown audit secondary index field "+strconv.Quote(value))
	}
}
