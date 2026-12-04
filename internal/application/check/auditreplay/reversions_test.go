package auditreplay

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestAuditReplayReversionsUseScratchWords(t *testing.T) {
	t.Parallel()

	const ledger = "ledger"
	logger := logging.Testing()
	meter := noop.NewMeterProvider().Meter("checker.audit_replay")
	config := DefaultConfig()
	config.RotationInterval = 1
	replayCache, err := cache.New(config.RotationInterval, meter)
	require.NoError(t, err)
	store, err := newScratchStore(t.TempDir(), logger, meter, config)
	require.NoError(t, err)

	var registry *state.StateRegistry
	setup := scratchSetup(pebbleReplayFixture{store}, config)
	configure := setup.ConfigureDerived
	setup.ConfigureDerived = func(reg *state.StateRegistry, derived *state.DerivedRegistry) {
		registry = reg
		configure(reg, derived)
	}
	replayer, err := state.NewAuditReplayer(logger, "test-cluster", store, replayCache, setup, nil)
	if err != nil {
		require.NoError(t, errors.Join(err, store.Close()))
	}
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	apply := func(order *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger,
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: order,
			},
		}}}
	}
	create := func() *raftcmdpb.Order {
		return apply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
			CreateTransaction: &raftcmdpb.CreateTransactionOrder{Postings: []*commonpb.Posting{{
				Source:      "world",
				Destination: "alice",
				Asset:       "USD/2",
				Amount:      commonpb.NewUint256FromUint64(1),
			}}},
		}})
	}
	revert := func(id uint64) *raftcmdpb.Order {
		return apply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
			RevertTransaction: &raftcmdpb.RevertTransactionOrder{TransactionId: id},
		}})
	}
	replay := func(at uint64, orders ...*raftcmdpb.Order) []*commonpb.Log {
		t.Helper()
		logs, err := replayer.Replay(&commonpb.Timestamp{Data: at}, orders)
		require.NoError(t, err)

		return logs
	}

	replay(1, createLedgerOrder(ledger))
	require.Len(t, replay(2, create(), create(), create()), 3)
	require.Len(t, replay(3, revert(1)), 1)
	require.Len(t, replay(4, revert(2), revert(3)), 2)
	require.Empty(t, registry.Reversions, "the offline replay must never populate the live bitset")

	// The second proposal must preserve the prior persisted bit as well as
	// both of its own updates to that same word.
	word, err := newReversionWordReader(store)(ledger, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(1<<1|1<<2|1<<3), word)

	_, err = replayer.Replay(&commonpb.Timestamp{Data: 5}, []*raftcmdpb.Order{revert(1)})
	require.ErrorContains(t, err, "transaction 1 is already reverted")
}

func TestAuditReplayReversionReaderSeparatesAbsenceFromReadFailure(t *testing.T) {
	t.Parallel()

	disk := &replayKeyDisk{}
	read := newReversionWordReader(disk)
	word, err := read("ledger", 0)
	require.NoError(t, err)
	require.Zero(t, word)

	disk.err = errors.New("scratch read failed")
	_, err = read("ledger", 0)
	require.ErrorIs(t, err, disk.err)

	disk.err, disk.data = nil, []byte{1}
	_, err = read("ledger", 0)
	require.ErrorContains(t, err, "expected 8 bytes, got 1")
}
