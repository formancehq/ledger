package domain

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/blake3"

	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
)

func TestPreparationFingerprintEncoding(t *testing.T) {
	t.Parallel()

	key := NewVolumeKey("ledger", "wallet", "USD/2", "")
	canonical := key.Bytes()
	readKey := blake3.Sum256(append(binary.AppendUvarint([]byte{0x01, 0x01}, uint64(len(canonical))), canonical...))
	absent := blake3.Sum256([]byte{0x02})
	presentEmpty := blake3.Sum256([]byte{0x02, 0x00})
	outputKey := blake3.Sum256(append(binary.AppendUvarint([]byte{0x03, 0x01}, uint64(len(canonical))), canonical...))

	var journal PreparationReadJournal
	read, err := journal.Begin(attrcode.Volume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("", false))
	read, err = journal.Begin(attrcode.Volume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("", true))

	require.Len(t, journal.Reads(), 2)
	require.Equal(t, append(readKey[:16:16], absent[:16]...), journal.Reads()[0])
	require.Equal(t, append(readKey[:16:16], presentEmpty[:16]...), journal.Reads()[1])
	require.Equal(t, outputKey[:16], PreparationOutputFingerprint(0x01, key))
}

func TestPreparationReadJournalDistinguishesAttributesWithSameKey(t *testing.T) {
	t.Parallel()

	key := LedgerKey{Name: "ledger"}
	var journal PreparationReadJournal
	read, err := journal.Begin(attrcode.Ledger, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("ledger state", true))

	check := VerifyPreparationReads(journal.Reads())
	_, err = check.Begin(attrcode.Boundary, key)
	require.ErrorContains(t, err, "read 0: read differs from the declared call")
	read, err = check.Begin(attrcode.Ledger, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("ledger state", true))
	require.NoError(t, check.Complete())
}

func TestPreparationReadJournalBoundsRepeatedReads(t *testing.T) {
	t.Parallel()

	key := NumscriptVersionKey{LedgerName: "ledger", Name: "script"}
	budget := PreparationReadBudget{recorded: maxPreparationReadsPerBatch - maxPreparationReadsPerOrder - 1}
	journal := budget.NewJournal()
	for range maxPreparationReadsPerOrder {
		read, err := journal.Begin(attrcode.NumscriptVersion, key)
		require.NoError(t, err)
		require.NoError(t, read.Observe("1.0.0", true))
	}
	require.Len(t, journal.Reads(), maxPreparationReadsPerOrder)
	require.Equal(t, journal.Reads()[0], journal.Reads()[maxPreparationReadsPerOrder-1])
	_, sizeErr := journal.Begin(attrcode.NumscriptVersion, key)
	require.Equal(t, &ErrExecutionPlanTooLarge{
		Size: maxPreparationReadsPerOrder + 1, Limit: maxPreparationReadsPerOrder, Unit: "reads per order",
	}, sizeErr)

	next := budget.NewJournal()
	read, err := next.Begin(attrcode.NumscriptVersion, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("1.0.0", true))
	_, sizeErr = next.Begin(attrcode.NumscriptVersion, key)
	require.Equal(t, &ErrExecutionPlanTooLarge{
		Size: maxPreparationReadsPerBatch + 1, Limit: maxPreparationReadsPerBatch, Unit: "reads per batch",
	}, sizeErr)
	require.Len(t, next.Reads(), 1)
}

func TestPreparationReadJournalChecksCallOrderAndPresence(t *testing.T) {
	t.Parallel()

	first := NumscriptVersionKey{LedgerName: "ledger", Name: "first"}
	second := NumscriptVersionKey{LedgerName: "ledger", Name: "second"}
	recorder := &PreparationReadJournal{}
	read, err := recorder.Begin(attrcode.NumscriptVersion, first)
	require.NoError(t, err)
	require.NoError(t, read.Observe("", false))
	read, err = recorder.Begin(attrcode.NumscriptVersion, second)
	require.NoError(t, err)
	require.NoError(t, read.Observe("1.0.0", true))

	check := VerifyPreparationReads(recorder.Reads())
	_, err = check.Begin(attrcode.NumscriptVersion, second)
	require.IsType(t, &ErrInvalidExecutionPlan{}, err)
	require.ErrorContains(t, err, "read 0: read differs")
	read, err = check.Begin(attrcode.NumscriptVersion, first)
	require.NoError(t, err)
	require.ErrorIs(t, read.Observe("", true), ErrStaleInputsResolution)

	require.NoError(t, read.Observe("", false))
	require.ErrorContains(t, check.Complete(), "read 1: unconsumed reads")
	read, err = check.Begin(attrcode.NumscriptVersion, second)
	require.NoError(t, err)
	require.NoError(t, read.Observe("1.0.0", true))
	require.NoError(t, check.Complete())
	_, err = check.Begin(attrcode.NumscriptVersion, second)
	require.ErrorContains(t, err, "read 2: unexpected additional read")
}

func TestPreparationExecutionJournalTracksChangedBalance(t *testing.T) {
	t.Parallel()

	key := NewVolumeKey("ledger", "wallet", "USD/2", "")
	recorder := &PreparationReadJournal{}
	read, err := recorder.Begin(attrcode.Volume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("10", true))

	check := VerifyPreparationReads(recorder.Reads())
	check.VerifyExecution(func(byte, AttributeKey) bool {
		t.Fatal("matching read must reach the ordinary coverage gate")

		return false
	})
	require.False(t, check.ExecutionInputChanged())
	read, err = check.Begin(attrcode.Volume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("20", true))
	require.True(t, check.ExecutionInputChanged())
	require.NoError(t, check.Complete())
}
