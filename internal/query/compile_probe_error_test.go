package query

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

type closeFailingExistenceIter struct {
	closeErr error
	closed   int
}

func (*closeFailingExistenceIter) First() bool  { return true }
func (*closeFailingExistenceIter) Key() []byte  { return []byte("key") }
func (*closeFailingExistenceIter) Error() error { return nil }
func (it *closeFailingExistenceIter) Close() error {
	it.closed++

	return it.closeErr
}

func TestPebbleExistenceProbesPropagateCloseOnlyError(t *testing.T) {
	t.Parallel()
	closeErr := errors.New("iterator close failed")
	for _, tc := range []struct {
		name  string
		probe func(existenceIterator) (bool, error)
	}{
		{"prefix", boundedIterHasFirst},
		{"exact key", func(it existenceIterator) (bool, error) { return boundedIterHasExactKey(it, []byte("key")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			iter := &closeFailingExistenceIter{closeErr: closeErr}
			found, err := tc.probe(iter)
			require.False(t, found)
			require.ErrorIs(t, err, closeErr)
			require.Equal(t, 1, iter.closed)
		})
	}
}

// A flushed table makes First perform a filesystem read after NewIter succeeds.
func TestPebbleExistenceProbesPropagatePositioningError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		key   []byte
		probe func(*pebble.DB) (bool, error)
	}{
		{"account", accountProbeKey(), func(db *pebble.DB) (bool, error) { return pebbleAccountExists(db, "ledger", "account") }},
		{"transaction", txProbeKey(), func(db *pebble.DB) (bool, error) { return pebbleTxExists(db, "ledger", 1) }},
		{"key", []byte("key"), func(db *pebble.DB) (bool, error) { return pebbleKeyExists(db, []byte("key")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			toggle := &errorfs.Toggle{Injector: errorfs.ErrInjected.If(errorfs.Reads)}
			fs := errorfs.Wrap(vfs.NewMem(), toggle)
			db, err := pebble.Open("test", &pebble.Options{FS: fs})
			require.NoError(t, err)
			defer func() { toggle.Off(); require.NoError(t, db.Close()) }()
			require.NoError(t, db.Set(tc.key, []byte("value"), pebble.Sync))
			require.NoError(t, db.Flush())
			toggle.On()
			found, err := tc.probe(db)
			require.False(t, found)
			require.ErrorContains(t, err, "injected error")
			ctx := &compileCtx{kb: dal.NewKeyBuilder(), pebbleReader: db, indexReader: db, ledgerName: "ledger"}
			var compileErr, reverseErr error
			switch tc.name {
			case "account":
				ctx.target = commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS
				_, compileErr = compileAddressExact[readstore.Asc](ctx, "account", commonpb.AddressRole_ADDRESS_ROLE_ANY)
				_, reverseErr = compileAddressExact[readstore.Desc](ctx, "account", commonpb.AddressRole_ADDRESS_ROLE_ANY)
			case "transaction":
				ctx.target = commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS
				one := uint64(1)
				cond := &commonpb.UintCondition{Min: &one, Max: &one}
				_, compileErr = compileTxIDCondition[readstore.Asc](ctx, cond)
				_, reverseErr = compileTxIDCondition[readstore.Desc](ctx, cond)
			}
			if tc.name != "key" {
				require.ErrorContains(t, compileErr, "injected error")
				require.ErrorContains(t, reverseErr, "injected error")
				var filter *commonpb.QueryFilter
				if tc.name == "account" {
					filter = &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Address{Address: &commonpb.AddressMatch{
						Role: commonpb.AddressRole_ADDRESS_ROLE_ANY, Match: &commonpb.AddressMatch_HardcodedExact{HardcodedExact: "account"},
					}}}
				} else {
					one := uint64(1)
					filter = &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{BuiltinUint: &commonpb.BuiltinUintCondition{
						Field: commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ID,
						Cond:  &commonpb.UintCondition{Min: &one, Max: &one},
					}}}
				}
				options := CompileOptions{IndexReader: db, MainReader: db, KeyBuilder: ctx.kb, Target: ctx.target, LedgerName: "ledger"}
				_, err = Compile(filter, options)
				require.ErrorContains(t, err, "injected error")
				_, err = CompileReverse(filter, options)
				require.ErrorContains(t, err, "injected error")
			}
			toggle.Off()
			found, err = tc.probe(db)
			require.NoError(t, err)
			require.True(t, found)
		})
	}
}

func accountProbeKey() []byte {
	key := make([]byte, 2+dal.LedgerNameFixedSize+len("account")+2)
	key[0], key[1] = dal.BucketZoneAttributes, dal.SubAttrVolume
	copy(key[2:], "ledger")
	copy(key[2+dal.LedgerNameFixedSize:], "account")
	key[len(key)-2] = dal.CanonicalKeySepVolume

	return dal.DefaultBucketKey(key...)
}

func txProbeKey() []byte {
	key := make([]byte, 2+dal.LedgerNameFixedSize+1+8)
	key[0], key[1] = dal.BucketZoneAttributes, dal.SubAttrTransaction
	copy(key[2:], "ledger")
	key[2+dal.LedgerNameFixedSize] = dal.CanonicalKeySepTransaction
	binary.BigEndian.PutUint64(key[len(key)-8:], 1)

	return dal.DefaultBucketKey(key...)
}
