package policyrecord

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/encoding/protowire"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func testPolicy(ledger string, count int) *commonpb.LedgerInfo {
	info := &commonpb.LedgerInfo{
		Name: ledger, Id: 14, CreatedAt: &commonpb.Timestamp{Data: 1}, DeletedAt: &commonpb.Timestamp{Data: 9},
		MetadataSchema: &commonpb.MetadataSchema{
			AccountFields:     make(map[string]*commonpb.MetadataFieldSchema),
			TransactionFields: make(map[string]*commonpb.MetadataFieldSchema),
			LedgerFields:      make(map[string]*commonpb.MetadataFieldSchema),
		},
		AccountTypes: make(map[string]*commonpb.AccountType),
		Metadata:     make(map[string]*commonpb.MetadataValue),
	}
	info.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 50, protowire.VarintType), 7))
	info.GetMetadataSchema().ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 50, protowire.VarintType), 11))
	for i := range count {
		field := fmt.Sprintf("field-%04d", i)
		info.GetAccountTypes()[field] = &commonpb.AccountType{Name: "embedded-" + field, Pattern: "users:" + field}
		info.GetMetadataSchema().GetAccountFields()[field] = &commonpb.MetadataFieldSchema{}
		info.GetMetadataSchema().GetTransactionFields()[field] = &commonpb.MetadataFieldSchema{Type: commonpb.MetadataType_METADATA_TYPE_UINT64}
		info.GetMetadataSchema().GetLedgerFields()[field] = &commonpb.MetadataFieldSchema{Type: commonpb.MetadataType_METADATA_TYPE_BOOL}
		info.GetMetadata()[field] = commonpb.NewStringValue("original")
	}

	return info
}

func writePolicy(t *testing.T, store *dal.Store, projection Projection, owner string, value *commonpb.LedgerInfo) {
	t.Helper()
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	manifest, err := Stage(batch, projection, owner, value)
	require.NoError(t, err)
	key, err := OwnerKey(projection, owner)
	require.NoError(t, err)
	require.NoError(t, batch.SetBytes(key, manifest))
	require.NoError(t, batch.Commit())
}

func readPolicyManifest(t *testing.T, reader dal.PebbleReader, projection Projection, owner string) (*Record, int) {
	t.Helper()
	key, err := OwnerKey(projection, owner)
	require.NoError(t, err)
	raw, err := dal.GetValue(reader, key)
	require.NoError(t, err)
	value, split, err := Decode(raw)
	require.NoError(t, err)
	require.True(t, split)

	return value, len(raw)
}

func TestLedgerPolicyReassemblesIndependentCopiesAfterFlush(t *testing.T) {
	t.Parallel()

	const owner = "ledger"
	const count = 2048
	canonical := testPolicy(owner, count)
	global := testPolicy("different-embedded-name", 1)
	global.GetAccountTypes()["nil-value"] = nil
	path := t.TempDir()
	newStore := func() *dal.Store {
		t.Helper()
		store, err := dal.NewStore(path, logging.Testing(), noop.Meter{}, dal.DefaultConfig())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })

		return store
	}
	store := newStore()
	writePolicy(t, store, Canonical, owner, canonical)
	writePolicy(t, store, Global, owner, global)
	// A similarly named ledger must not collide with either namespace.
	writePolicy(t, store, Canonical, owner+"-longer", testPolicy(owner+"-longer", 2))
	require.NoError(t, store.Flush())
	require.NoError(t, store.Close())
	store = newStore()
	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	record, size := readPolicyManifest(t, reader, Canonical, owner)
	require.Less(t, size, 256)
	require.Empty(t, record.Shell().GetAccountTypes())
	require.Empty(t, record.Shell().GetMetadataSchema().GetAccountFields())
	visited := 0
	require.NoError(t, record.VisitFields(t.Context(), dal.OrderedPebble(reader), Canonical, owner, func(field Field) error {
		visited++
		require.Less(t, len(field.Value), 128)

		return nil
	}))
	require.Equal(t, count*int(fieldKinds), visited)
	actual, err := record.Materialize(t.Context(), reader, Canonical, owner)
	require.NoError(t, err)
	require.Equal(t, canonical.MarshalDeterministicVT(nil), actual.MarshalDeterministicVT(nil))

	record, _ = readPolicyManifest(t, reader, Global, owner)
	actual, err = record.Materialize(t.Context(), reader, Global, owner)
	require.NoError(t, err)
	require.Equal(t, global.MarshalDeterministicVT(nil), actual.MarshalDeterministicVT(nil))
	require.Contains(t, actual.GetAccountTypes(), "nil-value")
	require.Nil(t, actual.GetAccountTypes()["nil-value"])
}

func TestLedgerPolicyReplacementKeepsPinnedOldView(t *testing.T) {
	t.Parallel()

	const owner = "ledger"
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.Meter{}, dal.DefaultConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	before, after := testPolicy(owner, 5), testPolicy(owner, 1)
	writePolicy(t, store, Canonical, owner, before)
	old, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, old.Close()) }()
	writePolicy(t, store, Canonical, owner, after)
	current, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, current.Close()) }()

	record, _ := readPolicyManifest(t, old, Canonical, owner)
	oldValue, err := record.Materialize(t.Context(), old, Canonical, owner)
	require.NoError(t, err)
	require.True(t, before.EqualVT(oldValue))
	record, _ = readPolicyManifest(t, current, Canonical, owner)
	newValue, err := record.Materialize(t.Context(), current, Canonical, owner)
	require.NoError(t, err)
	require.True(t, after.EqualVT(newValue))
}

func TestLedgerPolicyFieldScanRejectsDamagedRows(t *testing.T) {
	t.Parallel()
	const owner = "ledger"
	for _, tc := range []struct {
		name string
		want string
		edit func(*dal.WriteSession, []byte, []byte) error
	}{
		{"missing", "incomplete ledger policy", func(batch *dal.WriteSession, _ []byte, field []byte) error { return batch.DeleteKey(field) }},
		{"extra", "surplus ledger policy", func(batch *dal.WriteSession, prefix []byte, _ []byte) error {
			return batch.SetBytes(append(prefix, byte(AccountField), 'x'), []byte{1})
		}},
		{"invalid encoding", "invalid ledger policy field encoding", func(batch *dal.WriteSession, _ []byte, field []byte) error {
			return batch.SetBytes(field, []byte{0, 1})
		}},
		{"invalid kind", "invalid ledger policy field kind", func(batch *dal.WriteSession, prefix []byte, _ []byte) error {
			return batch.SetBytes(append(prefix, byte(fieldKinds), 'x'), []byte{1})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.Meter{}, dal.DefaultConfig())
			require.NoError(t, err)
			defer func() { require.NoError(t, store.Close()) }()
			writePolicy(t, store, Global, owner, testPolicy(owner, 1))
			prefix, err := ledgerPrefix(Global, owner)
			require.NoError(t, err)
			field := append(append([]byte(nil), prefix...), byte(AccountType))
			field = append(field, "field-0000"...)
			batch := store.OpenWriteSession()
			defer func() { require.NoError(t, batch.Cancel()) }()
			require.NoError(t, tc.edit(batch, prefix, field))
			require.NoError(t, batch.Commit())
			reader, err := store.NewReadHandle()
			require.NoError(t, err)
			defer func() { require.NoError(t, reader.Close()) }()
			record, _ := readPolicyManifest(t, reader, Global, owner)
			require.ErrorContains(t, record.VisitFields(t.Context(), dal.OrderedPebble(reader), Global, owner, func(Field) error { return nil }), tc.want)
		})
	}
}

func TestLedgerPolicyOwnerScanFindsUnclaimedFields(t *testing.T) {
	t.Parallel()

	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.Meter{}, dal.DefaultConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	writePolicy(t, store, Canonical, "ledger", testPolicy("ledger", 2))
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	_, err = Stage(batch, Global, "orphan", testPolicy("orphan", 1))
	require.NoError(t, err)
	require.NoError(t, batch.Commit()) // Deliberately omit the global manifest.
	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	var found []string
	require.NoError(t, ScanFieldOwners(t.Context(), dal.OrderedPebble(reader), func(projection Projection, ledger string) error {
		found = append(found, fmt.Sprintf("%d:%s", projection, ledger))

		return nil
	}))
	require.Equal(t, []string{"1:ledger", "2:orphan"}, found)
}
