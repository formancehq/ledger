//go:build s3

package store

import (
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/indexbuilder"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// requireRestoredBalanceIndex rebuilds a fresh peer store from the offline
// bootstrap's second restored checkpoint, then verifies its mutated balance.
func requireRestoredBalanceIndex(t *testing.T, restored *dal.Store, amount int64) {
	t.Helper()
	rs, err := readstore.New(t.TempDir(), logging.NopZap(), readstore.DefaultConfig())
	require.NoError(t, err)
	defer func() { require.NoError(t, rs.Close()) }()
	builder := indexbuilder.NewBuilder(restored, rs, attributes.New(), logging.NopZap(), noop.NewMeterProvider().Meter("restored-balances"), 0)
	builder.SetNotifications(signal.NewNotifications())
	builder.Start()
	defer builder.Stop()
	prefix := readstore.BalanceIndexPrefixV(dal.NewKeyBuilder(), "retry", "USD", 2, "", 1)
	prefix = readstore.EncodeBalance(prefix, big.NewInt(amount))
	require.Eventually(t, func() bool {
		it, err := readstore.NewEventResolveIterator(rs.DB(), prefix, ^uint64(0))
		if err != nil {
			return false
		}
		defer it.Close()
		found := it.Next() && string(it.Current()) == "alice"

		return found && !it.Next() && it.Err() == nil
	}, 10*time.Second, 10*time.Millisecond, "restored logs must rebuild the second checkpoint's exact balance")
}
