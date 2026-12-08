package processing

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// coverageMissDescribable is a domain.UncommittedFailure carrying the COVERAGE_MISS
// reason — the same reason a real *state.ErrCoverageMiss carries. The processing
// package cannot import *state.ErrCoverageMiss directly (import cycle: state
// imports processing), so this stand-in reproduces the reason the apply path
// keys on. TestCoverageMissSurvivesNumscriptLibrary in internal/infra/state
// proves the concrete *state.ErrCoverageMiss round-trips with this same reason.
type coverageMissDescribable struct{}

func (coverageMissDescribable) Error() string               { return "preload coverage miss (test)" }
func (coverageMissDescribable) Kind() ledgerproto.ErrorKind { return ledgerproto.KindInternal }
func (coverageMissDescribable) Reason() string              { return domain.ErrReasonCoverageMiss }
func (coverageMissDescribable) UncommittedFailure()         {}

// staleScript reads a balance DURING dependency resolution via balance() in a
// var origin, so the apply-path re-resolution consults the Scope for @wallet's
// USD/2 balance. (A plain bounded source only records the dependency; its
// balance is not read at resolution time, so it would not exercise the read.)
const staleScript = `
	vars { monetary $amt = balance(@wallet, USD/2) }
	send $amt (source = @wallet destination = @out)
`

func newNumscriptProducer() *numscriptPostingProducer {
	return &numscriptPostingProducer{
		cache:      numscript.NewNumscriptCache(16),
		ledgerName: "test",
		assetCache: map[string]cachedAssetPrecision{},
	}
}

func newJournaledNumscriptProducer(t *testing.T) *numscriptPostingProducer {
	t.Helper()
	producer := newNumscriptProducer()
	var journal domain.PreparationReadJournal
	_, err := numscript.PrepareNumscriptDependencies(producer.cache, staleScript, nil, "test", redirectedSource{}, false, &journal)
	require.NoError(t, err)
	require.NotEmpty(t, journal.Reads())
	producer.preparation = orderPreparation{
		outcome: raftcmdpb.PreparationReadJournal_EXECUTION_READY,
		reads:   domain.VerifyPreparationReadsStrictly(journal.Reads()),
	}

	return producer
}

// TestProduce_CoverageMissDuringExecutionIsLoudNotStale is regression #2: when
// apply-time re-resolution derives a key admission never declared, the gated
// Scope returns a coverage-contract error. It MUST surface loudly (the coverage
// reason), NOT be masked as retryable stale — masking it would spin the client
// in an infinite re-admit loop against the same missing declaration.
func TestProduce_CoverageMissDuringExecutionIsLoudNotStale(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	volumes := setupVolumesStub(mockStore)

	// The @wallet balance read fails with a coverage-contract violation.
	volumes.onGet(func(k domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		return nil, coverageMissDescribable{}
	})

	producer := newJournaledNumscriptProducer(t)

	_, err := producer.produceExecution(mockStore, "test", false, &commonpb.Script{Plain: staleScript})

	require.NotNil(t, err)
	require.NotErrorIs(t, err, domain.ErrStaleInputsResolution,
		"a coverage-contract violation must NOT be masked as stale (infinite re-admit loop)")

	var describable domain.UncommittedFailure
	require.ErrorAs(t, err, &describable)
	require.Equal(t, domain.ErrReasonCoverageMiss, describable.Reason(),
		"the coverage-contract violation must surface loudly with its own reason")
}

// TestProduce_InvalidExecutionPlanDuringExecutionIsLoudNotStale mirrors
// regression #2 for the other coverage-contract error, *domain.ErrInvalidExecutionPlan.
func TestProduce_InvalidExecutionPlanDuringExecutionIsLoudNotStale(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	volumes := setupVolumesStub(mockStore)

	sentinel := &domain.ErrInvalidExecutionPlan{Reason_: "undeclared key"}
	volumes.onGet(func(k domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		return nil, sentinel
	})

	producer := newJournaledNumscriptProducer(t)

	_, err := producer.produceExecution(mockStore, "test", false, &commonpb.Script{Plain: staleScript})

	require.NotNil(t, err)
	require.NotErrorIs(t, err, domain.ErrStaleInputsResolution)

	var invalid *domain.ErrInvalidExecutionPlan
	require.ErrorAs(t, err, &invalid, "the invalid-execution-plan violation must surface loudly")
}

// The focused unit test for the discriminator itself now lives with the
// discriminator: TestCoverageContractViolation in internal/domain/coverage_test.go
// (EN-1379 promoted the private isCoverageContractViolation to the shared
// domain.CoverageContractViolation). The tests above keep exercising this
// package's use of it through produce(), which is the behaviour that matters
// here.
