package accounttype

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestResolveOrderBoundary(t *testing.T) {
	t.Parallel()
	const normal = commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
	const transient = commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
	const ephemeral = commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL
	for _, test := range []struct {
		name        string
		start       uint64
		delta       int64
		persistence commonpb.AccountTypePersistence
		live        uint64
		closes      bool
		err         error
	}{
		{name: "empty normal", persistence: normal},
		{name: "empty transient", persistence: transient},
		{name: "metadata only ephemeral", persistence: ephemeral, closes: true},
		{name: "held second cell", start: 2, delta: -1, persistence: ephemeral, live: 1},
		{name: "terminal ephemeral drain", start: 1, delta: -1, persistence: ephemeral, closes: true},
		{name: "normal drain retains account", start: 1, delta: -1, persistence: normal},
		{name: "transient drain retains account", start: 1, delta: -1, persistence: transient},
		{name: "fund fresh lifetime", delta: 1, persistence: ephemeral, live: 1},
		{name: "temporary zero has no net transition", start: 1, persistence: ephemeral, live: 1},
		{name: "underflow clamps prediction", delta: -1, persistence: ephemeral, closes: true, err: ErrLiveCellCountUnderflow},
		{name: "underflow does not close normal", delta: -1, persistence: normal, err: ErrLiveCellCountUnderflow},
		{name: "overflow", start: math.MaxUint64, delta: 1, persistence: ephemeral, live: math.MaxUint64, err: ErrLiveCellCountOverflow},
		{name: "largest valid increase", start: 1 << 63, delta: math.MaxInt64, persistence: ephemeral, live: math.MaxUint64},
		{name: "minimum signed delta", start: 1 << 63, delta: math.MinInt64, persistence: ephemeral, closes: true},
		{name: "minimum signed delta underflow", start: (1 << 63) - 1, delta: math.MinInt64, persistence: ephemeral, closes: true, err: ErrLiveCellCountUnderflow},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			live, closes, err := ResolveOrderBoundary(test.start, test.delta, test.persistence)
			require.ErrorIs(t, err, test.err)
			require.Equal(t, test.live, live)
			require.Equal(t, test.closes, closes)
		})
	}
}
