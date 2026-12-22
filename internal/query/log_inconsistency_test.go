package query

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// newGetterWithEntries returns a MockPebbleGetter that resolves every Get call
// against the given map: hits return the bytes, misses return pebble.ErrNotFound.
func newGetterWithEntries(t *testing.T, entries map[string][]byte) *MockPebbleGetter {
	t.Helper()

	g := NewMockPebbleGetter(gomock.NewController(t))
	g.EXPECT().Get(gomock.Any()).DoAndReturn(func(key []byte) ([]byte, io.Closer, error) {
		if v, ok := entries[string(key)]; ok {
			return v, io.NopCloser(nil), nil
		}

		return nil, nil, pebble.ErrNotFound
	}).AnyTimes()

	return g
}

// newGetterAlwaysErr returns a MockPebbleGetter whose Get always fails with err.
func newGetterAlwaysErr(t *testing.T, err error) *MockPebbleGetter {
	t.Helper()

	g := NewMockPebbleGetter(gomock.NewController(t))
	g.EXPECT().Get(gomock.Any()).Return(nil, nil, err).AnyTimes()

	return g
}

// newGetterUnused returns a MockPebbleGetter that records no expectations —
// any Get call will fail the test. Useful when the caller must short-circuit
// before any read happens.
func newGetterUnused(t *testing.T) *MockPebbleGetter {
	t.Helper()

	return NewMockPebbleGetter(gomock.NewController(t))
}

func ledgerLogIndexValue(seq uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, seq)

	return buf
}

func logID8(id uint64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, id)

	return buf
}

// TestReadLedgerLogsCompiled_HappyPath asserts the function still returns the
// expected global sequences when the per-ledger log index is healthy.
func TestReadLedgerLogsCompiled_HappyPath(t *testing.T) {
	t.Parallel()

	const ledgerName = "test"
	kb := dal.NewKeyBuilder()
	entries := map[string][]byte{
		string(readstore.LedgerLogKey(kb, ledgerName, 10)): ledgerLogIndexValue(1010),
		string(readstore.LedgerLogKey(kb, ledgerName, 20)): ledgerLogIndexValue(2020),
		string(readstore.LedgerLogKey(kb, ledgerName, 30)): ledgerLogIndexValue(3030),
	}

	cur, err := ReadLedgerLogsCompiled(
		context.Background(),
		nil, // pebble reader unused in this path (cursor.Next is not called)
		newGetterWithEntries(t, entries),
		ledgerName,
		[][]byte{logID8(10), logID8(20), logID8(30)},
	)
	require.NoError(t, err)

	lc, ok := cur.(*ledgerLogCursor)
	require.True(t, ok)
	require.Equal(t, []uint64{1010, 2020, 3030}, lc.seqs)
}

// TestReadLedgerLogsCompiled_MalformedLogIDBytes asserts that a logID with
// the wrong byte length surfaces as ErrIndexInconsistent rather than being
// silently skipped (#192).
func TestReadLedgerLogsCompiled_MalformedLogIDBytes(t *testing.T) {
	t.Parallel()

	_, err := ReadLedgerLogsCompiled(
		context.Background(),
		nil, newGetterUnused(t),
		"test",
		[][]byte{{0x01, 0x02}}, // logID is only 2 bytes — caught before any Get
	)

	require.Error(t, err)

	var inc *domain.ErrIndexInconsistent
	require.ErrorAs(t, err, &inc)
	require.Contains(t, inc.Detail, "unexpected length 2")
}

// TestReadLedgerLogsCompiled_IndexGetError asserts that any error from the
// per-ledger log index lookup (including pebble.ErrNotFound — the filter
// index produced the logID, so a miss is structurally inconsistent) surfaces
// as ErrIndexInconsistent rather than silently dropping the entry.
func TestReadLedgerLogsCompiled_IndexGetError(t *testing.T) {
	t.Parallel()

	const ledgerName = "test"

	_, err := ReadLedgerLogsCompiled(
		context.Background(),
		nil,
		newGetterAlwaysErr(t, pebble.ErrNotFound),
		ledgerName,
		[][]byte{logID8(99)},
	)

	require.Error(t, err)

	var inc *domain.ErrIndexInconsistent
	require.ErrorAs(t, err, &inc)
	require.Contains(t, inc.Detail, "logID=99")
}

// An actual read-index IO failure can contain an internal filesystem path.
// Keep its diagnostic detail while the type supplies a safe API presentation.
func TestReadLedgerLogsCompiled_IndexGetErrorPublicDetails(t *testing.T) {
	t.Parallel()

	const cause = "open /private/ledger/index/000123.sst: permission denied"
	_, err := ReadLedgerLogsCompiled(
		context.Background(), nil, newGetterAlwaysErr(t, errors.New(cause)),
		"test", [][]byte{logID8(99)},
	)
	var inc *domain.ErrIndexInconsistent
	require.ErrorAs(t, err, &inc)
	require.Equal(t, "reading per-ledger log index for logID=99: "+cause, inc.Detail)
	require.Contains(t, inc.Error(), cause)

	message, metadata, overridden := domain.PublicErrorDetails(inc)
	require.True(t, overridden)
	require.Equal(t, "index is inconsistent", message)
	require.Empty(t, metadata)
	require.Equal(t, domain.ErrReasonIndexInconsistent, inc.Reason())
	require.Equal(t, ledgerproto.KindInternal, inc.Kind())
}

// TestReadLedgerLogsCompiled_MalformedIndexValue asserts that an index entry
// whose value isn't an 8-byte sequence surfaces as ErrIndexInconsistent.
// Pre-fix the loop silently skipped these — a hash check on the index store
// would still pass, but the query result would lose entries.
func TestReadLedgerLogsCompiled_MalformedIndexValue(t *testing.T) {
	t.Parallel()

	const ledgerName = "test"
	kb := dal.NewKeyBuilder()
	entries := map[string][]byte{
		string(readstore.LedgerLogKey(kb, ledgerName, 5)): {0xAB}, // 1 byte instead of 8
	}

	_, err := ReadLedgerLogsCompiled(
		context.Background(),
		nil,
		newGetterWithEntries(t, entries),
		ledgerName,
		[][]byte{logID8(5)},
	)

	require.Error(t, err)

	var inc *domain.ErrIndexInconsistent
	require.ErrorAs(t, err, &inc)
	require.Contains(t, inc.Detail, "logID=5")
	require.Contains(t, inc.Detail, "unexpected length 1")
}
