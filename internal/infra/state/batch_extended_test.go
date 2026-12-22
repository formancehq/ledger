package state

import (
	"context"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	libtime "github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// TestDeleteLedgerData_RemovesLedgerMetadata pins the deletion cascade's
// coverage of SubAttrLedgerMetadata: business metadata for a deleted ledger
// must be physically removed in the same batch, and another ledger's rows
// must survive untouched.
func TestDeleteLedgerData_RemovesLedgerMetadata(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	attrs := attributes.New()

	batch := s.OpenWriteSession()
	for _, ledger := range []string{"doomed", "kept"} {
		_, err := attrs.LedgerMetadata.Set(batch,
			domain.LedgerMetadataKey{LedgerName: ledger, Key: "team"}.Bytes(),
			commonpb.NewStringValue("payments"))
		require.NoError(t, err)
	}
	require.NoError(t, batch.Commit())

	batch = s.OpenWriteSession()
	require.NoError(t, DeleteLedgerData(batch, "doomed"))
	require.NoError(t, batch.Commit())

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	gone, err := attrs.LedgerMetadata.Get(handle, domain.LedgerMetadataKey{LedgerName: "doomed", Key: "team"}.Bytes())
	require.NoError(t, err)
	require.Nil(t, gone, "deleted ledger's metadata must be physically removed by the cascade")

	survives, err := attrs.LedgerMetadata.Get(handle, domain.LedgerMetadataKey{LedgerName: "kept", Key: "team"}.Bytes())
	require.NoError(t, err)
	require.NotNil(t, survives, "another ledger's metadata must survive the cascade")
}

func TestSaveMaintenanceMode(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Default: not in maintenance mode
	enabled, err := query.ReadMaintenanceMode(s)
	require.NoError(t, err)
	require.False(t, enabled)

	// Enable maintenance mode
	batch := s.OpenWriteSession()
	require.NoError(t, SaveMaintenanceMode(batch, true))
	require.NoError(t, batch.Commit())

	enabled, err = query.ReadMaintenanceMode(s)
	require.NoError(t, err)
	require.True(t, enabled)

	// Disable maintenance mode
	batch = s.OpenWriteSession()
	require.NoError(t, SaveMaintenanceMode(batch, false))
	require.NoError(t, batch.Commit())

	enabled, err = query.ReadMaintenanceMode(s)
	require.NoError(t, err)
	require.False(t, enabled)
}

func TestSaveSinkConfig(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	attr := attributes.NewAttribute[*commonpb.SinkConfig](dal.SubAttrSinkConfig)

	// Save a sink config via attribute
	config := &commonpb.SinkConfig{
		Name: "my-sink",
		Type: &commonpb.SinkConfig_Http{Http: &commonpb.HttpSinkConfig{Endpoint: "http://example.com"}},
	}
	batch := s.OpenWriteSession()
	_, err := attr.Set(batch, domain.SinkConfigKey{Name: "my-sink"}.Bytes(), config)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	// Read it back via attribute
	readBack, err := attr.Get(s, domain.SinkConfigKey{Name: "my-sink"}.Bytes())
	require.NoError(t, err)
	require.NotNil(t, readBack)
	require.Equal(t, "my-sink", readBack.GetName())
}

func TestDeleteSinkConfig(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	attr := attributes.NewAttribute[*commonpb.SinkConfig](dal.SubAttrSinkConfig)

	// Save a config
	batch := s.OpenWriteSession()
	_, err := attr.Set(batch, domain.SinkConfigKey{Name: "sink-to-delete"}.Bytes(), &commonpb.SinkConfig{
		Name: "sink-to-delete",
		Type: &commonpb.SinkConfig_Http{Http: &commonpb.HttpSinkConfig{Endpoint: "http://example.com"}},
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	// Delete it
	batch = s.OpenWriteSession()
	require.NoError(t, attr.Delete(batch, domain.SinkConfigKey{Name: "sink-to-delete"}.Bytes()))
	require.NoError(t, batch.Commit())

	// Verify it's gone
	readBack, err := attr.Get(s, domain.SinkConfigKey{Name: "sink-to-delete"}.Bytes())
	require.NoError(t, err)
	require.Nil(t, readBack)
}

func TestSetSinkCursor(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	batch := s.OpenWriteSession()
	require.NoError(t, SetSinkCursor(batch, "my-sink", 42))
	require.NoError(t, batch.Commit())

	// Read back via direct key access
	kb := dal.NewKeyBuilder()
	kb.PutDefaultBucketZonePrefix(dal.BucketZoneSettings, dal.SubBucketSinkCursor).PutString("my-sink")
	val, closer, err := s.Get(kb.Build())
	require.NoError(t, err)

	defer func() { _ = closer.Close() }()

	require.Len(t, val, 8)
}

func TestSetSinkStatus(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	status := &commonpb.SinkStatus{
		SinkName: "test-sink",
		Cursor:   42,
	}
	batch := s.OpenWriteSession()
	require.NoError(t, SetSinkStatus(batch, status))
	require.NoError(t, batch.Commit())

	// Verify by reading back
	kb := dal.NewKeyBuilder()
	kb.PutDefaultBucketZonePrefix(dal.BucketZoneSettings, dal.SubBucketSinkStatus).PutString("test-sink")
	val, closer, err := s.Get(kb.Build())
	require.NoError(t, err)

	defer func() { _ = closer.Close() }()

	require.NotEmpty(t, val)
}

func TestClearSinkStatus(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Set a status
	batch := s.OpenWriteSession()
	require.NoError(t, SetSinkStatus(batch, &commonpb.SinkStatus{
		SinkName: "clear-me",
		Cursor:   10,
	}))
	require.NoError(t, batch.Commit())

	// Clear it
	batch = s.OpenWriteSession()
	require.NoError(t, ClearSinkStatus(batch, "clear-me"))
	require.NoError(t, batch.Commit())

	// Verify it's gone
	kb := dal.NewKeyBuilder()
	kb.PutDefaultBucketZonePrefix(dal.BucketZoneSettings, dal.SubBucketSinkStatus).PutString("clear-me")
	_, _, err := s.Get(kb.Build())
	require.ErrorIs(t, err, pebble.ErrNotFound)
}

func Test_appendAuditEntries(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	entries := []*auditpb.AuditEntry{
		{Sequence: 1, ProposalId: 10, Timestamp: commonpb.NewTimestamp(libtime.Now())},
		{Sequence: 2, ProposalId: 20, Timestamp: commonpb.NewTimestamp(libtime.Now())},
		{Sequence: 3, ProposalId: 30, Timestamp: commonpb.NewTimestamp(libtime.Now())},
	}

	batch := s.OpenWriteSession()
	require.NoError(t, appendAuditEntries(batch, entries...))
	require.NoError(t, batch.Commit())

	// Verify we can read them back
	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	lastSeq, err := query.ReadLastAuditSequence(handle)
	require.NoError(t, err)
	require.Equal(t, uint64(3), lastSeq)

	// Read single entry
	entry, err := query.ReadAuditEntry(context.Background(), s, 2)
	require.NoError(t, err)
	require.Equal(t, uint64(2), entry.GetSequence())
	require.Equal(t, uint64(20), entry.GetProposalId())

	// Read non-existent entry
	_, err = query.ReadAuditEntry(context.Background(), s, 999)
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestSetAppliedIndexAndTimestamp(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	batch := s.OpenWriteSession()
	require.NoError(t, SetAppliedIndex(batch, 42))
	require.NoError(t, StoreLastAppliedTimestamp(batch, 1700000000))
	require.NoError(t, batch.Commit())

	idx, err := query.ReadLastAppliedIndex(s)
	require.NoError(t, err)
	require.Equal(t, uint64(42), idx)

	ts, err := query.ReadLastAppliedTimestamp(s)
	require.NoError(t, err)
	require.Equal(t, uint64(1700000000), ts)
}

func TestReadTransactionState(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	txAttr := attributes.NewAttribute[*commonpb.TransactionState](dal.SubAttrTransaction)

	// Store state for two different transactions
	batch := s.OpenWriteSession()
	_, err := txAttr.Set(batch,
		domain.TransactionKey{LedgerName: "test", ID: 100}.Bytes(),
		&commonpb.TransactionState{CreatedByLog: 1},
	)
	require.NoError(t, err)
	_, err = txAttr.Set(batch,
		domain.TransactionKey{LedgerName: "test", ID: 200}.Bytes(),
		&commonpb.TransactionState{CreatedByLog: 2},
	)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	// Read state for transaction 100
	state, err := query.ReadTransactionState(context.Background(), s, txAttr, "test", 100)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, uint64(1), state.GetCreatedByLog())

	// Read state for transaction 200
	state, err = query.ReadTransactionState(context.Background(), s, txAttr, "test", 200)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, uint64(2), state.GetCreatedByLog())

	// Read state for non-existent transaction
	state, err = query.ReadTransactionState(context.Background(), s, txAttr, "test", 999)
	require.NoError(t, err)
	require.Nil(t, state)
}

func TestReadLastAuditSequence(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	// Empty store
	seq, err := query.ReadLastAuditSequence(handle)
	require.NoError(t, err)
	require.Equal(t, uint64(0), seq)

	// Add audit entries
	batch := s.OpenWriteSession()
	require.NoError(t, appendAuditEntries(batch,
		&auditpb.AuditEntry{Sequence: 10, Timestamp: commonpb.NewTimestamp(libtime.Now())},
		&auditpb.AuditEntry{Sequence: 20, Timestamp: commonpb.NewTimestamp(libtime.Now())},
		&auditpb.AuditEntry{Sequence: 30, Timestamp: commonpb.NewTimestamp(libtime.Now())},
	))
	require.NoError(t, batch.Commit())

	seq, err = query.ReadLastAuditSequence(handle)
	require.NoError(t, err)
	require.Equal(t, uint64(30), seq)
}

func TestReadSigningKeysCursorFunc(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	// Empty store
	cursor, err := query.ReadSigningKeysCursor(context.Background(), handle)
	require.NoError(t, err)

	var keys []*commonpb.SigningKey

	for {
		key, curErr := cursor.Next()
		if curErr != nil {
			break
		}

		keys = append(keys, key)
	}

	_ = cursor.Close()

	require.Empty(t, keys)

	// Add signing keys with parent hierarchy
	pubKey1 := make([]byte, 32)
	pubKey2 := make([]byte, 32)

	for i := range pubKey1 {
		pubKey1[i] = byte(i)
		pubKey2[i] = byte(i + 50)
	}

	batch := s.OpenWriteSession()
	require.NoError(t, SaveSigningKey(batch, "root-key", keystore.PublicKey{Bytes: pubKey1}, ""))
	require.NoError(t, SaveSigningKey(batch, "child-key", keystore.PublicKey{Bytes: pubKey2}, "root-key"))
	require.NoError(t, batch.Commit())

	cursor, err = query.ReadSigningKeysCursor(context.Background(), handle)
	require.NoError(t, err)

	keys = nil

	for {
		key, curErr := cursor.Next()
		if curErr != nil {
			break
		}

		keys = append(keys, key)
	}

	_ = cursor.Close()

	require.Len(t, keys, 2)

	// Find the child key
	var childKey *commonpb.SigningKey

	for _, k := range keys {
		if k.GetKeyId() == "child-key" {
			childKey = k

			break
		}
	}

	require.NotNil(t, childKey)
	require.Equal(t, "root-key", childKey.GetParentKeyId())
}

func TestReadAuditEntry(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)

	// Non-existent entry
	_, err := query.ReadAuditEntry(context.Background(), s, 99)
	require.ErrorIs(t, err, domain.ErrNotFound)

	// Add entry and read back
	batch := s.OpenWriteSession()
	require.NoError(t, appendAuditEntries(batch,
		&auditpb.AuditEntry{
			Sequence:   42,
			ProposalId: 100,
			Timestamp:  commonpb.NewTimestamp(libtime.Now()),
		},
	))
	require.NoError(t, batch.Commit())

	entry, err := query.ReadAuditEntry(context.Background(), s, 42)
	require.NoError(t, err)
	require.Equal(t, uint64(42), entry.GetSequence())
	require.Equal(t, uint64(100), entry.GetProposalId())
}

func appendAuditEntries(b *dal.WriteSession, entries ...*auditpb.AuditEntry) error {
	for _, entry := range entries {
		if err := persistAuditEntry(b, entry); err != nil {
			return err
		}
	}

	return nil
}

// TestDefaultBucketPhysicalKeys exercises the production batch writers and
// inspects the actual on-disk keys independently of the schema helpers.
func TestDefaultBucketPhysicalKeys(t *testing.T) {
	t.Parallel()

	s := newTestStore(t)
	batch := s.OpenWriteSession()
	require.NoError(t, SaveLedger(batch, "default-ledger", &commonpb.LedgerInfo{Name: "default-ledger"}))
	require.NoError(t, AppendLogs(batch, []*commonpb.Log{{Sequence: 1}}))
	require.NoError(t, appendAuditEntries(batch, &auditpb.AuditEntry{Sequence: 1}))
	require.NoError(t, SaveIdempotencyKey(batch, "key", &commonpb.IdempotencyKeyValue{FirstLogSequence: 1}))
	require.NoError(t, StoreNextLedgerID(batch, 2))
	attrs := attributes.New()
	canonical := domain.LedgerMetadataKey{LedgerName: "default-ledger", Key: "team"}.Bytes()
	_, err := attrs.LedgerMetadata.Set(batch, canonical, commonpb.NewStringValue("payments"))
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	envelope := []byte{0x09, 0, 0, 0, 0, 0, 0, 0, 0}
	keys := [][]byte{
		append([]byte{0x06, 0x03}, "default-ledger\x00"...),
		{0x04, 0x01, 0, 0, 0, 0, 0, 0, 0, 1},
		{0x04, 0x02, 0, 0, 0, 0, 0, 0, 0, 1},
		append([]byte{0x05, 0x01}, HashIdempotencyKey("key").Bytes()...),
		append([]byte{dal.BucketZoneAttributes, dal.SubAttrLedgerMetadata}, canonical...),
	}
	for _, body := range keys {
		value, err := dal.GetValue(s, append(append([]byte(nil), envelope...), body...))
		require.NoError(t, err)
		require.NotNil(t, value, "prefixed row %x", body)

		value, err = dal.GetValue(s, body)
		require.NoError(t, err)
		require.Nil(t, value, "unprefixed row %x", body)
	}

	value, err := dal.GetValue(s, []byte{0x06, 0x10})
	require.NoError(t, err)
	require.Equal(t, []byte{0, 0, 0, 2}, value)
}
