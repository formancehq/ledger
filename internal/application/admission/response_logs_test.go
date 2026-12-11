package admission

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type responseAuditReadCounter struct {
	dal.PebbleReader

	auditReads int
	logReads   int
}

func (c *responseAuditReadCounter) Get(key []byte) ([]byte, io.Closer, error) {
	if bytes.HasPrefix(key, dal.DefaultBucketKey(dal.BucketZoneHistory, dal.SubHistoryAudit)) {
		c.auditReads++
	}
	if bytes.HasPrefix(key, dal.DefaultBucketKey(dal.BucketZoneHistory, dal.SubHistoryLog)) {
		c.logReads++
	}

	return c.PebbleReader.Get(key)
}

func TestResolveResponseLogsReadsIndividualLogRows(t *testing.T) {
	t.Parallel()
	store := createTestStore(t)
	const logCount = 64
	keys := dal.NewKeyBuilder()
	references := make([]*raftcmdpb.CreatedLogOrReference, 0, logCount)
	batch := store.OpenWriteSession()
	for seq := uint64(1); seq <= logCount; seq++ {
		key := keys.PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryLog).PutUint64(seq).Build()
		require.NoError(t, batch.SetProto(key, &commonpb.Log{}))
		references = append(references, &raftcmdpb.CreatedLogOrReference{
			Type: &raftcmdpb.CreatedLogOrReference_ReferenceSequence{ReferenceSequence: seq},
		})
	}
	require.NoError(t, batch.Commit())

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()

	reader := &responseAuditReadCounter{PebbleReader: handle}
	opens := 0
	logs, err := resolveResponseLogs(t.Context(), references, func() (dal.PebbleReader, error) {
		opens++

		return reader, nil
	})
	require.NoError(t, err)
	require.Len(t, logs, logCount)
	for index, log := range logs {
		require.Equal(t, uint64(index+1), log.GetSequence())
	}
	require.Equal(t, 1, opens)
	require.Zero(t, reader.auditReads)
	require.Equal(t, logCount, reader.logReads)
}
