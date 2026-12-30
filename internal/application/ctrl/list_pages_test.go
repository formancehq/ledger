package ctrl

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

func pageToken(key string, back bool) string {
	return pagecursor.Cursor{Key: key, Back: back}.Encode()
}

// collectPage drains a page and returns its rows' keys and its links.
func collectPage[T any](t *testing.T, page query.Page[T], keyOf func(T) string) (keys []string, next, previous string) {
	t.Helper()

	rows, err := cursor.Collect[T](page)
	require.NoError(t, err)

	keys = []string{}
	for _, row := range rows {
		keys = append(keys, keyOf(row))
	}

	next, previous = page.Links()

	return keys, next, previous
}

func TestListTransactions_PageRequest(t *testing.T) {
	t.Parallel()

	const ledger = "main"

	logger := logging.FromContext(logging.TestingContext())
	store := newCtrlTestStore(t)
	attrs := attributes.New()

	for id := range uint64(3) {
		seedCreatedTransaction(t, store, attrs, ledger, id, id+1, &commonpb.Transaction{Id: id})
	}

	rs, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rs.Close()) })

	controller := NewDefaultController(nil, store, logger, attrs, rs, nil, noop.NewMeterProvider().Meter("test"), nil)

	list := func(opts *commonpb.ListOptions) (query.Page[*commonpb.Transaction], error) {
		return controller.ListTransactions(t.Context(), &servicepb.ListTransactionsRequest{Ledger: ledger, Options: opts})
	}

	page, err := list(&commonpb.ListOptions{PageSize: 1, Reverse: true})
	require.NoError(t, err)
	keys, next, _ := collectPage(t, page, transactionKey)
	require.Equal(t, []string{"0"}, keys)
	require.Equal(t, pageToken("0", false), next)

	// Key "0" is a position, distinct from no cursor.
	page, err = list(&commonpb.ListOptions{PageSize: 1, Reverse: true, Cursor: next})
	require.NoError(t, err)
	keys, _, previous := collectPage(t, page, transactionKey)
	require.Equal(t, []string{"1"}, keys)
	require.Equal(t, pageToken("1", true), previous)

	page, err = list(&commonpb.ListOptions{PageSize: 1, Reverse: true, Cursor: previous})
	require.NoError(t, err)
	keys, _, _ = collectPage(t, page, transactionKey)
	require.Equal(t, []string{"0"}, keys)

	var invalid *query.ErrInvalidCursor

	_, err = list(&commonpb.ListOptions{Cursor: pageToken("users:1", false)})
	require.ErrorAs(t, err, &invalid, "non-decimal key")

	_, err = list(&commonpb.ListOptions{Cursor: "!!!"})
	require.ErrorAs(t, err, &invalid, "malformed token")
}

func TestLogKeyWithoutApplyPayloadIsEmpty(t *testing.T) {
	t.Parallel()

	require.Empty(t, logKey(&commonpb.Log{}), "a bogus \"0\" key would loop the client on the same page")
}

func TestListLedgers_PageRequest(t *testing.T) {
	t.Parallel()

	logger := logging.FromContext(logging.TestingContext())
	store := newCtrlTestStore(t)

	batch := store.OpenWriteSession()
	for _, name := range []string{"delta", "alpha", "echo", "charlie", "bravo"} {
		require.NoError(t, state.SaveLedger(batch, name, &commonpb.LedgerInfo{Name: name}))
	}
	require.NoError(t, batch.Commit())

	controller := NewDefaultController(nil, store, logger, attributes.New(), nil, nil, noop.NewMeterProvider().Meter("test"), nil)

	list := func(opts *commonpb.ListOptions) ([]string, string, string) {
		t.Helper()

		page, err := controller.ListLedgers(t.Context(), &servicepb.ListLedgersRequest{Options: opts})
		require.NoError(t, err)

		return collectPage(t, page, ledgerKey)
	}

	keys, next, _ := list(&commonpb.ListOptions{PageSize: 2})
	require.Equal(t, []string{"alpha", "bravo"}, keys)

	keys, _, previous := list(&commonpb.ListOptions{PageSize: 2, Cursor: next})
	require.Equal(t, []string{"charlie", "delta"}, keys)

	keys, _, _ = list(&commonpb.ListOptions{PageSize: 2, Cursor: previous})
	require.Equal(t, []string{"alpha", "bravo"}, keys)

	keys, next, _ = list(&commonpb.ListOptions{PageSize: 2, Reverse: true})
	require.Equal(t, []string{"echo", "delta"}, keys)

	keys, _, _ = list(&commonpb.ListOptions{PageSize: 2, Reverse: true, Cursor: next})
	require.Equal(t, []string{"charlie", "bravo"}, keys)
}

func TestListSigningKeys_SortedBeforePaging(t *testing.T) {
	t.Parallel()

	logger := logging.FromContext(logging.TestingContext())
	store := newCtrlTestStore(t)

	ids := []string{"k5", "k3", "k1", "k4", "k2"}

	batch := store.OpenWriteSession()
	for _, id := range ids {
		require.NoError(t, state.SaveSigningKey(batch, id, keystore.PublicKey{Bytes: bytes.Repeat([]byte{1}, 32)}, ""))
	}
	require.NoError(t, batch.Commit())

	controller := NewDefaultController(nil, store, logger, attributes.New(), nil, nil, noop.NewMeterProvider().Meter("test"), nil)

	var (
		got    []string
		resume string
	)

	for range ids {
		page, err := controller.ListSigningKeys(t.Context(), &servicepb.ListSigningKeysRequest{Options: &commonpb.ListOptions{PageSize: 2, Cursor: resume}})
		require.NoError(t, err)

		keys, next, _ := collectPage(t, page, signingKeyID)
		got = append(got, keys...)

		if next == "" {
			break
		}

		resume = next
	}

	require.Equal(t, []string{"k1", "k2", "k3", "k4", "k5"}, got)
}
