package check

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAuditHashStreamDropsOversizedItemGroupAndPreservesDigest(t *testing.T) {
	t.Parallel()

	const sequence = 7
	store := createTestStore(t)
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	order := bytes.Repeat([]byte{0x3f}, 32<<10)
	header, previous := []byte{1, 2, 3}, []byte{4, 5, 6}
	chunks := [][]byte{header}
	for i := uint32(0); i <= auditItemBufferBytes/uint32(len(order)); i++ {
		item := &auditpb.AuditItem{OrderIndex: i, SerializedOrder: order, LogSequence: 11 + uint64(i)}
		chunks = append(chunks, state.BuildPerItemPayload(item))
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(sequence).PutUint32(i).Build()
		require.NoError(t, batch.SetProto(key, item))
	}
	require.NoError(t, batch.Commit())
	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	stream, err := newAuditItemStream(reader)
	require.NoError(t, err)
	defer func() { require.NoError(t, stream.Close()) }()

	streamHash := auditHashStream{key: "test-audit-key"}
	for _, version := range []uint32{0, uint32(commonpb.HashAlgorithm_HASH_ALGORITHM_XXH3), math.MaxUint32, 0} {
		gen := processing.NewHashGenerator(commonpb.HashAlgorithm(version), streamHash.key) // #nosec G115 -- Exercise the same enum conversion as the released checker.
		_, expected := gen.Compute(nil, previous, chunks)
		items, actual, buffered, err := streamHash.read(t.Context(), stream, &auditpb.AuditEntry{
			Sequence: sequence, HashVersion: version,
		}, header, previous)
		require.NoError(t, err)
		require.Equal(t, expected, actual)
		require.False(t, buffered)
		require.Nil(t, items)
	}

	visit := authenticatedAuditItems(t.Context(), stream, sequence, nil, false)
	for range 2 {
		var count uint32
		require.NoError(t, visit(func(item *auditpb.AuditItem) error {
			require.Equal(t, count, item.GetOrderIndex())
			require.Equal(t, order, item.GetSerializedOrder())
			count++

			return nil
		}))
		require.Len(t, chunks, int(count)+1)
	}
}
