package domain

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/seqcheck"
)

// Compile-time strict equality checks tying Gobra constants to math.MaxUint64 / math.MaxUint32.
var (
	_ [math.MaxUint64 - seqcheck.MaxSequenceUint64]struct{}
	_ [seqcheck.MaxSequenceUint64 - math.MaxUint64]struct{}
	_ [math.MaxUint32 - seqcheck.MaxSequenceUint32]struct{}
	_ [seqcheck.MaxSequenceUint32 - math.MaxUint32]struct{}
)

func TestCheckedNextSequence(t *testing.T) {
	t.Parallel()

	t.Run("ordinary value", func(t *testing.T) {
		t.Parallel()

		next, err := CheckedNextSequence(41, SequenceCounterTransactionID)
		require.Nil(t, err)
		require.Equal(t, uint64(42), next)
	})

	t.Run("max minus one remains valid", func(t *testing.T) {
		t.Parallel()

		next, err := CheckedNextSequence(math.MaxUint64-1, SequenceCounterLog)
		require.Nil(t, err)
		require.Equal(t, uint64(math.MaxUint64), next)
	})

	t.Run("max fails explicitly instead of wrapping", func(t *testing.T) {
		t.Parallel()

		next, err := CheckedNextSequence(math.MaxUint64, SequenceCounterAudit)
		require.Zero(t, next)
		require.Equal(t, SequenceCounterAudit, err.Counter)
		require.Equal(t, ErrReasonSequenceExhausted, err.Reason())
		_, uncommitted := any(err).(UncommittedFailure)
		require.True(t, uncommitted)
		_, auditable := any(err).(SerializableError)
		require.False(t, auditable)
	})
}

func TestCheckedNextLedgerID(t *testing.T) {
	t.Parallel()

	t.Run("advances", func(t *testing.T) {
		next, err := CheckedNextLedgerID(41)
		require.Nil(t, err)
		require.Equal(t, uint32(42), next)
	})

	t.Run("rejects wrap", func(t *testing.T) {
		next, err := CheckedNextLedgerID(math.MaxUint32)
		require.Zero(t, next)
		require.NotNil(t, err)
		require.Equal(t, SequenceCounterLedgerID, err.Counter)
	})
}
