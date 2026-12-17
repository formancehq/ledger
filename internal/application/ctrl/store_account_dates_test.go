package ctrl

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAccountDatesComeFromIncarnation(t *testing.T) {
	t.Parallel()

	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	attrs := attributes.New()
	const ledger = "dates"
	const address = "users:alice"
	accountKey := domain.AccountKey{LedgerName: ledger, Account: address}
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, ledger, &commonpb.LedgerInfo{Name: ledger}))
	_, err = attrs.AccountIncarnation.Set(batch, accountKey.Bytes(), &commonpb.AccountIncarnation{
		InsertedAt: &commonpb.Timestamp{Data: 100},
		UpdatedAt:  &commonpb.Timestamp{Data: 200},
		FirstUsage: &commonpb.Timestamp{Data: 50},
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	controller := NewDefaultController(nil, store, logger, attrs, nil, nil, meter, nil)
	got, err := controller.GetAccount(t.Context(), ledger, address, GetAccountOptions{})
	require.NoError(t, err)
	require.Equal(t, uint64(100), got.GetInsertionDate().GetData())
	require.Equal(t, uint64(200), got.GetUpdatedAt().GetData())
	require.Equal(t, uint64(50), got.GetFirstUsage().GetData())
	body, err := json.Marshal(got)
	require.NoError(t, err)
	require.Contains(t, string(body), `"insertionDate":`)
	require.Contains(t, string(body), `"updatedAt":`)
	require.Contains(t, string(body), `"firstUsage":`)

	// ListAccounts and prepared account queries use this same enrichment path.
	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	listed, err := query.EnrichAccounts([][]byte{[]byte(address)}, controller.entityEnricher(), handle, ledger)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	require.Equal(t, got.GetInsertionDate().GetData(), listed[0].GetInsertionDate().GetData())
	require.Equal(t, got.GetUpdatedAt().GetData(), listed[0].GetUpdatedAt().GetData())
	require.Equal(t, got.GetFirstUsage().GetData(), listed[0].GetFirstUsage().GetData())

	batch = store.OpenWriteSession()
	_, err = attrs.AccountIncarnation.Set(batch, accountKey.Bytes(), &commonpb.AccountIncarnation{
		InsertedAt: &commonpb.Timestamp{Data: 100},
		UpdatedAt:  &commonpb.Timestamp{Data: 300},
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	// The listing's existing read handle keeps all account fields at one snapshot.
	frozen, err := query.EnrichAccounts([][]byte{[]byte(address)}, controller.entityEnricher(), handle, ledger)
	require.NoError(t, err)
	require.Equal(t, uint64(200), frozen[0].GetUpdatedAt().GetData())
	latest, err := controller.GetAccount(t.Context(), ledger, address, GetAccountOptions{})
	require.NoError(t, err)
	require.Equal(t, uint64(100), latest.GetInsertionDate().GetData())
	require.Equal(t, uint64(300), latest.GetUpdatedAt().GetData())
}

func TestAccountDatesAbsentWithoutIncarnation(t *testing.T) {
	t.Parallel()

	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	got, err := scanAccount(handle, attributes.New(), "ledger", "users:alice", false)
	require.NoError(t, err)
	require.Nil(t, got.GetInsertionDate())
	require.Nil(t, got.GetUpdatedAt())
	require.Nil(t, got.GetFirstUsage())
}

func TestGetAccountAbsentEphemeralReturnsNotFound(t *testing.T) {
	t.Parallel()
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	attrs := attributes.New()
	const ledger = "accounts"
	const ephemeral = "holds:one"
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, ledger, &commonpb.LedgerInfo{
		Name: ledger,
		AccountTypes: map[string]*commonpb.AccountType{
			"holds": {Name: "holds", Pattern: "holds:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		},
	}))
	require.NoError(t, batch.Commit())
	controller := NewDefaultController(nil, store, logger, attrs, nil, nil, meter, nil)

	_, err = controller.GetAccount(t.Context(), ledger, ephemeral, GetAccountOptions{})
	var notFound *commonpb.NotFoundError
	require.True(t, errors.As(err, &notFound), "absent EPHEMERAL account must be a point-read miss")
	// The production point-read path must populate and reuse the compiled chart.
	require.Len(t, controller.accountTypes.entries, 1)
	cached := controller.accountTypes.entries[ledger].Value.(*accountTypeCacheEntry)
	require.Len(t, cached.compiled, 1)
	first := &cached.compiled[0]
	_, err = controller.GetAccount(t.Context(), ledger, ephemeral, GetAccountOptions{})
	require.True(t, errors.As(err, &notFound))
	require.Same(t, first, &controller.accountTypes.entries[ledger].Value.(*accountTypeCacheEntry).compiled[0])
	normal, err := controller.GetAccount(t.Context(), ledger, "users:never-used", GetAccountOptions{})
	require.NoError(t, err)
	require.Equal(t, "users:never-used", normal.GetAddress())

	key := domain.AccountKey{LedgerName: ledger, Account: ephemeral}
	batch = store.OpenWriteSession()
	_, err = attrs.AccountIncarnation.Set(batch, key.Bytes(), &commonpb.AccountIncarnation{
		Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, BirthSequence: 1,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	current, err := controller.GetAccount(t.Context(), ledger, ephemeral, GetAccountOptions{})
	require.NoError(t, err)
	require.Equal(t, ephemeral, current.GetAddress())

	batch = store.OpenWriteSession()
	require.NoError(t, attrs.AccountIncarnation.Delete(batch, key.Bytes()))
	require.NoError(t, batch.Commit())
	_, err = controller.GetAccount(t.Context(), ledger, ephemeral, GetAccountOptions{})
	require.True(t, errors.As(err, &notFound))
}

func TestGetAccountChartCacheUsesRequestSnapshot(t *testing.T) {
	t.Parallel()
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	frozen, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, frozen.Close()) })
	const ledger = "chart"
	chart := &commonpb.LedgerInfo{Name: ledger, AccountTypes: map[string]*commonpb.AccountType{
		"holds": {Name: "holds", Pattern: "holds:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
	}}
	for _, target := range []*dal.Store{store, frozen} {
		batch := target.OpenWriteSession()
		require.NoError(t, state.SaveLedger(batch, ledger, chart))
		require.NoError(t, batch.Commit())
	}
	controller := NewDefaultController(nil, store, logger, attributes.New(), nil, nil, meter, nil)
	checkpoint := controller.WithStores(frozen, nil)
	_, err = controller.GetAccount(t.Context(), ledger, "holds:one", GetAccountOptions{})
	var notFound *commonpb.NotFoundError
	require.ErrorAs(t, err, &notFound)
	// Removing the chart makes the same unused address a normal account.
	chart.AccountTypes = nil
	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, ledger, chart))
	require.NoError(t, batch.Commit())
	_, err = controller.GetAccount(t.Context(), ledger, "holds:one", GetAccountOptions{})
	require.NoError(t, err)
	_, err = checkpoint.GetAccount(t.Context(), ledger, "holds:one", GetAccountOptions{})
	require.ErrorAs(t, err, &notFound)
	// Replace the same named type and change its segment constraint. Both must
	// invalidate the live match without changing the historical answer.
	chart.AccountTypes = map[string]*commonpb.AccountType{"holds": {
		Name: "holds", Pattern: "holds:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
		SegmentTypes: map[string]*commonpb.SegmentType{"id": {Constraint: &commonpb.SegmentType_Regex{Regex: "two"}}},
	}}
	batch = store.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, ledger, chart))
	require.NoError(t, batch.Commit())
	_, err = controller.GetAccount(t.Context(), ledger, "holds:one", GetAccountOptions{})
	require.NoError(t, err)
	_, err = controller.GetAccount(t.Context(), ledger, "holds:two", GetAccountOptions{})
	require.ErrorAs(t, err, &notFound)
	_, err = checkpoint.GetAccount(t.Context(), ledger, "holds:one", GetAccountOptions{})
	require.ErrorAs(t, err, &notFound)
	_, err = controller.GetAccount(t.Context(), ledger, "holds:one", GetAccountOptions{})
	require.NoError(t, err)
}
