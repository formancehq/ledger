package domain

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"

	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
)

func TestPreparationFingerprintEncoding(t *testing.T) {
	t.Parallel()

	key := NewVolumeKey("ledger", "wallet", "USD/2", "")
	canonical := key.Bytes()
	readKey := xxh3.Hash(append(binary.AppendUvarint([]byte{0x01, 0x01}, uint64(len(canonical))), canonical...))
	absent := xxh3.Hash([]byte{0x02})
	presentEmpty := xxh3.Hash([]byte{0x02, 0x00})

	var journal PreparationReadJournal
	read, err := journal.Begin(attrcode.Volume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("", false))
	read, err = journal.Begin(attrcode.Volume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("", true))

	require.Len(t, journal.Reads(), 2)
	require.Equal(t, binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, readKey), absent), journal.Reads()[0])
	require.Equal(t, binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(nil, readKey), presentEmpty), journal.Reads()[1])
}

func TestReadPreparationAttribute(t *testing.T) {
	t.Parallel()

	const kind = attrcode.NumscriptVersion
	key := NumscriptVersionKey{LedgerName: "ledger", Name: "script"}
	projectAbsent := func(string) (string, bool) { return "", false }
	loadEmpty := func() (string, error) { return "", nil }
	failed := errors.New("attribute read failed")
	var recorder PreparationReadJournal

	_, journalErr, readErr := ReadPreparationAttribute(&recorder, kind, key,
		func() (string, error) { return "", failed }, projectAbsent)
	require.ErrorIs(t, readErr, failed)
	require.NoError(t, journalErr)
	require.Empty(t, recorder.Reads())

	_, journalErr, readErr = ReadPreparationAttribute(&recorder, kind, key, loadEmpty, projectAbsent)
	require.NoError(t, readErr)
	require.NoError(t, journalErr)
	require.Len(t, recorder.Reads(), 1)

	verifier := VerifyPreparationReadsStrictly(recorder.Reads())
	_, journalErr, readErr = ReadPreparationAttribute(verifier, kind, NumscriptVersionKey{LedgerName: "ledger", Name: "other"},
		func() (string, error) {
			t.Fatal("a mismatched key must be rejected before the read")

			return "", nil
		}, projectAbsent)
	require.NoError(t, readErr)
	require.ErrorContains(t, journalErr, "read differs from the declared call")

	_, journalErr, readErr = ReadPreparationAttribute(verifier, kind, key, loadEmpty, func(value string) (string, bool) {
		return value, true
	})
	require.NoError(t, readErr)
	require.ErrorIs(t, journalErr, ErrStaleInputsResolution)

	_, journalErr, readErr = ReadPreparationAttribute(verifier, kind, key, loadEmpty, projectAbsent)
	require.NoError(t, readErr)
	require.NoError(t, journalErr)
	require.NoError(t, verifier.Complete())
}

func TestPreparationReadJournalDistinguishesAttributesWithSameKey(t *testing.T) {
	t.Parallel()

	key := LedgerKey{Name: "ledger"}
	var journal PreparationReadJournal
	read, err := journal.Begin(attrcode.Ledger, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("ledger state", true))

	check := VerifyPreparationReadsStrictly(journal.Reads())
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

	check := VerifyPreparationReadsStrictly(recorder.Reads())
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

	selector := NumscriptVersionKey{LedgerName: "ledger", Name: "transfer"}
	key := NewVolumeKey("ledger", "wallet", "USD/2", "")
	recorder := &PreparationReadJournal{}
	read, err := recorder.Begin(attrcode.NumscriptVersion, selector)
	require.NoError(t, err)
	require.NoError(t, read.Observe("1.0.0", true))
	read, err = recorder.Begin(attrcode.Volume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("10", true))

	check := VerifyPreparationReadsStrictly(recorder.Reads())
	read, err = check.Begin(attrcode.NumscriptVersion, selector)
	require.NoError(t, err)
	require.ErrorIs(t, read.Observe("2.0.0", true), ErrStaleInputsResolution)
	require.NoError(t, read.Observe("1.0.0", true))
	require.False(t, check.HasCoveredReads())

	check.VerifyCoveredReads(func(byte, AttributeKey) bool {
		t.Fatal("matching read must reach the ordinary coverage gate")

		return false
	})
	require.False(t, check.CoveredInputChanged())
	require.False(t, check.HasCoveredReads())
	read, err = check.Begin(attrcode.Volume, key)
	require.NoError(t, err)
	require.NoError(t, read.Observe("20", true))
	require.True(t, check.CoveredInputChanged())
	require.True(t, check.HasCoveredReads())
	require.NoError(t, check.Complete())
}

func TestAttributeReadInterceptorChecksCoverageBeforeTheJournalAndLookup(t *testing.T) {
	t.Parallel()

	const kind = attrcode.Ledger
	key := LedgerKey{Name: "ledger"}
	var journal PreparationReadJournal
	uncovered := errors.New("uncovered attribute")
	loads := 0
	interceptor := AttributeReadInterceptor[string]{
		CheckCoverage: func(code byte, readKey AttributeKey) error {
			require.Equal(t, kind, code)
			require.Equal(t, key, readKey)

			return uncovered
		},
		Journal: &journal,
	}
	load := func() (string, error) {
		loads++

		return "ledger state", nil
	}
	project := func(value string) (string, bool) { return value, true }

	_, journalErr, readErr := InterceptAttributeRead(interceptor, kind, key, load, project)
	require.ErrorIs(t, readErr, uncovered)
	require.NoError(t, journalErr)
	require.Zero(t, loads)
	require.Empty(t, journal.Reads())

	uncovered = nil
	value, journalErr, readErr := InterceptAttributeRead(interceptor, kind, key, load, project)
	require.NoError(t, readErr)
	require.NoError(t, journalErr)
	require.Equal(t, "ledger state", value)
	require.Equal(t, 1, loads)
	require.Len(t, journal.Reads(), 1)
}

func TestAttributeReadInterceptorValidatesBeforeComparingPresence(t *testing.T) {
	t.Parallel()

	const kind = attrcode.Transaction
	key := TransactionKey{LedgerName: "ledger", ID: 42}
	presence := func(present bool) (string, bool) { return "", present }
	var recorded PreparationReadJournal
	_, failure, err := ReadPreparationAttribute(&recorded, kind, key,
		func() (bool, error) { return false, nil }, presence)
	require.NoError(t, err)
	require.NoError(t, failure)
	invalid := &ErrTransactionStateInconsistent{TransactionID: key.ID, Operation: "test"}
	loads := 0
	load := func() (bool, error) {
		loads++

		return true, nil
	}
	interceptor := AttributeReadInterceptor[bool]{
		Journal: VerifyPreparationReadsStrictly(recorded.Reads()),
		ValidateBeforeObservation: func(present bool) Describable {
			require.True(t, present)

			return invalid
		},
	}

	_, failure, err = InterceptAttributeRead(interceptor, kind, key, load, presence)
	require.NoError(t, err)
	require.ErrorIs(t, failure, invalid)
	require.Equal(t, 1, loads)
	require.ErrorContains(t, interceptor.Journal.Complete(), "unconsumed reads")

	interceptor.ValidateBeforeObservation = func(bool) Describable { return nil }
	_, failure, err = InterceptAttributeRead(interceptor, kind, key, load, presence)
	require.NoError(t, err)
	require.ErrorIs(t, failure, ErrStaleInputsResolution)
	require.Equal(t, 2, loads)
}

func TestCatalogReadUsesCurrentPresenceAndChecksIdentity(t *testing.T) {
	t.Parallel()

	key := SinkConfigKey{Name: "sink"}
	var journal PreparationReadJournal
	_, failure, err := ReadCatalogPresence(&journal, attrcode.SinkConfig, key, func() (bool, error) { return false, nil })
	require.NoError(t, err)
	require.Nil(t, failure)

	verify := VerifyPreparationReadsStrictly(journal.Reads())
	verify.VerifyCoveredReads(nil)
	present, failure, err := ReadCatalogPresence(verify, attrcode.SinkConfig, key, func() (bool, error) { return true, nil })
	require.NoError(t, err)
	require.Nil(t, failure)
	require.True(t, present)
	require.Nil(t, verify.Complete())

	_, failure, err = ReadCatalogPresence(verify, attrcode.SinkConfig, SinkConfigKey{Name: "other"}, func() (bool, error) {
		t.Fatal("unexpected lookup must be refused before loading")

		return false, nil
	})
	require.NoError(t, err)
	require.IsType(t, &ErrInvalidExecutionPlan{}, failure)
}

func TestCurrentPrerequisiteDoesNotRelaxNextRead(t *testing.T) {
	t.Parallel()
	const ledger = "ledger"
	target := TransactionKey{LedgerName: ledger, ID: 42}
	var record PreparationReadJournal
	require.Nil(t, (LedgerPrerequisite{}).Observe(&record, ledger))
	observation, failure := record.Begin(attrcode.Transaction, target)
	require.Nil(t, failure)
	require.Nil(t, observation.Observe("", false))

	verify := VerifyPreparationReadsStrictly(record.Reads())
	require.True(t, verify.NextReadIs(attrcode.Ledger, LedgerKey{Name: ledger}))
	require.Nil(t, (LedgerPrerequisite{Present: true}).Observe(verify, ledger))
	require.Len(t, verify.RemainingReads(), 1)
	observation, failure = verify.Begin(attrcode.Transaction, target)
	require.Nil(t, failure)
	require.Equal(t, ErrStaleInputsResolution, observation.Observe("", true))
}
