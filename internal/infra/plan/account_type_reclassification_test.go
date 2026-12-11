package plan

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestScanIncarnationsMatchingEphemeralType(t *testing.T) {
	t.Parallel()
	logger := logging.FromContext(logging.TestingContext())
	store, err := dal.NewStore(t.TempDir(), logger, noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	attrs := attributes.New()
	batch := store.OpenWriteSession()
	for _, row := range []struct {
		ledger, account string
		persistence     commonpb.AccountTypePersistence
		birth, live     uint64
	}{
		{"l", "accounts:a", commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, 10, 0},
		{"l", "accounts:b", commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, 11, 1},
		{"l", "accounts:c", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, 12, 1},
		{"other", "accounts:d", commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, 13, 0},
		{"l", "other:e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, 14, 0},
	} {
		key := domain.AccountKey{LedgerName: row.ledger, Account: row.account}
		_, err := attrs.AccountIncarnation.Set(batch, key.Bytes(), &commonpb.AccountIncarnation{
			Persistence: row.persistence, BirthSequence: row.birth, LiveVolumeCount: row.live,
		})
		require.NoError(t, err)
	}
	require.NoError(t, batch.Commit())
	accountType := &commonpb.AccountType{Pattern: "accounts:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}
	builder := &Builder{store: store, maxPlanSize: 4}
	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	got, err := builder.ScanAccountTypeReclassification(t.Context(), handle, "l", accountType, nil)
	require.NoError(t, err)
	require.Equal(t, []ReclassificationAccount{
		{Key: domain.AccountKey{LedgerName: "l", Account: "accounts:a"}, BirthSequence: 10},
		{Key: domain.AccountKey{LedgerName: "l", Account: "accounts:b"}, BirthSequence: 11, LiveVolumeCount: 1},
	}, got)
	builder.maxPlanSize = 1
	_, err = builder.ScanAccountTypeReclassification(t.Context(), handle, "l", accountType, nil)
	require.ErrorAs(t, err, new(*domain.ErrExecutionPlanTooLarge))

	builder.maxPlanSize = 4
	exact := &commonpb.AccountType{Pattern: "accounts:a", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}
	got, err = builder.ScanAccountTypeReclassification(t.Context(), handle, "l", exact, nil)
	require.NoError(t, err)
	require.Equal(t, []ReclassificationAccount{{Key: domain.AccountKey{LedgerName: "l", Account: "accounts:a"}, BirthSequence: 10}}, got)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = builder.ScanAccountTypeReclassification(ctx, handle, "l", accountType, nil)
	require.ErrorIs(t, err, context.Canceled)
}
