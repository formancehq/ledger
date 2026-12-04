package check

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAuditItemStreamSequentialAndOutOfOrderSeek(t *testing.T) {
	t.Parallel()

	store := createTestStore(t)
	batch := store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()

	writeItem := func(seq uint64, idx uint32, payload string) {
		kb := dal.NewKeyBuilder()
		key := kb.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(seq).PutUint32(idx).Build()
		require.NoError(t, batch.SetProto(key, &auditpb.AuditItem{
			OrderIndex:      idx,
			SerializedOrder: []byte(payload),
			LogSequence:     seq,
		}))
	}

	writeItem(1, 0, "a0")
	writeItem(1, 1, "a1")
	writeItem(3, 0, "c0")
	writeItem(5, 0, "e0")
	require.NoError(t, batch.Commit())

	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })

	stream, err := newAuditItemStream(reader)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stream.Close()) })

	read := func(seq uint64) ([]*auditpb.AuditItem, error) {
		var got []*auditpb.AuditItem
		err := stream.Visit(seq, func(item *auditpb.AuditItem) error {
			got = append(got, item)

			return nil
		})

		return got, err
	}
	got, err := read(1)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Equal(t, []byte("a0"), got[0].GetSerializedOrder())
	require.Equal(t, []byte("a1"), got[1].GetSerializedOrder())

	// Missing sequence returns empty without skipping seq 3.
	got, err = read(2)
	require.NoError(t, err)
	require.Empty(t, got)

	got, err = read(3)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, []byte("c0"), got[0].GetSerializedOrder())

	// Out-of-order request falls back to SeekGE and stays accurate.
	got, err = read(1)
	require.NoError(t, err)
	require.Len(t, got, 2)

	got, err = read(5)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, []byte("e0"), got[0].GetSerializedOrder())
}
