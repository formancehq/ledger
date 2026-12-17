package admission

import (
	"context"
	"errors"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript/numscriptmock"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// missingVarScript fails dependency resolution deterministically WITHOUT reading
// any mutable state: the variable $m has no origin and no value is provided, so
// numscript's bindVars returns MissingVariableErr before any balance/metadata
// lookup is delegated to the store (MutableReadAttempted stays false).
const missingVarScript = `vars {
	monetary $m
}
send $m (
	source = @world
	destination = @dst
)`

// metaAbsentScript attempts a mutable metadata read (meta(@cfg,"dest")) and then
// fails resolution because the key is absent, so MutableReadAttempted is true.
const metaAbsentScript = `vars {
	account $dst = meta(@cfg, "dest")
}
send [USD 1] (
	source = @world
	destination = $dst
)`

// writeNumscriptRef persists a numscript content entry and advances the latest
// pointer so resolveNumscriptReference resolves both exact and latest selectors.
func writeNumscriptRef(t *testing.T, admission *Admission, ledger, name, version, content string) {
	t.Helper()

	batch := admission.store.OpenWriteSession()
	_, err := admission.attrs.NumscriptContent.Set(
		batch,
		domain.NumscriptEntryKey{LedgerName: ledger, Name: name, Version: version}.Bytes(),
		&commonpb.NumscriptInfo{Name: name, Content: content, Version: version},
	)
	require.NoError(t, err)
	_, err = admission.attrs.NumscriptVersion.Set(
		batch,
		domain.NumscriptVersionKey{LedgerName: ledger, Name: name}.Bytes(),
		&commonpb.NumscriptVersionValue{Version: version},
	)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
}

// referenceOrder builds a ledger-scoped CreateTransaction order that resolves a
// numscript by reference (name + version selector) instead of an inline script.
func referenceOrder(ledger, name, version string) *raftcmdpb.Order {
	return applyOrder(ledger, &raftcmdpb.LedgerApplyOrder{
		Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
			CreateTransaction: &raftcmdpb.CreateTransactionOrder{
				NumscriptReference: &raftcmdpb.NumscriptReference{Name: name, Version: version},
			},
		},
	})
}

// runResolveProvenance runs the extractPreloadNeeds + resolveScriptsAndEnrichNeeds
// pipeline the same way the real admission path does, returning the terminal
// error (nil when every order was forwarded or resolved).
func runResolveProvenance(t *testing.T, admission *Admission, orders []*raftcmdpb.Order, hasIdempotencyKey bool) error {
	t.Helper()

	// A single overlay is threaded through both phases, exactly as the real
	// Admit path does (extractPreloadNeeds seeds it, resolveScriptsAndEnrichNeeds
	// reads it back).
	overlay := newBulkOverlay()

	needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), orders, overlay)
	require.NoError(t, err)

	return admission.resolveScriptsAndEnrichNeeds(context.Background(), orders, overlay, needs, perOrder, hasIdempotencyKey)
}

// TestForwardOrFail_ProvenanceClassification covers the EN-1557 decision table:
// admission classifies a dependency-resolution failure by where the script
// comes from (the request or the library) plus read-attempt provenance (did
// resolution consult mutable balance/metadata before failing).
func TestForwardOrFail_ProvenanceClassification(t *testing.T) {
	t.Parallel()

	// REGRESSION (the EN-1557 fix): an inline script with a deterministic no-read
	// failure and an idempotency key must TERMINATE — surfacing the cause as a
	// *domain.BusinessError — and must NOT be forwarded as retryable
	// PRELOAD_UNAVAILABLE, which would loop forever since no frozen outcome can
	// ever exist.
	t.Run("inline deterministic no-read with key terminates (no forward)", func(t *testing.T) {
		t.Parallel()

		admission, _ := createTestAdmission(t, createTestStore(t))
		order := scriptOrder(testLedgerName, missingVarScript)

		err := runResolveProvenance(t, admission, []*raftcmdpb.Order{order}, true)

		var businessErr *domain.BusinessError
		require.ErrorAs(t, err, &businessErr, "an inline deterministic no-read failure must surface a terminal business error")
		require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome(),
			"the order must NOT be forwarded as PRELOAD_UNAVAILABLE — that is the loop this fix stops")
	})

	// Compilation rejects inline scaling before the VM can evaluate the balance
	// origin, including when the request carries an idempotency key.
	t.Run("inline scaling fails before reading balance", func(t *testing.T) {
		t.Parallel()

		const script = `
vars {
	monetary $amt = balance(@wallet, USD/2)
}
send $amt (
	source = @alice with scaling through @pool
	destination = @bob
)`

		admission, _ := createTestAdmission(t, createTestStore(t))
		order := scriptOrder(testLedgerName, script)

		err := runResolveProvenance(t, admission, []*raftcmdpb.Order{order}, false)

		var businessErr *domain.BusinessError
		require.ErrorAs(t, err, &businessErr,
			"unsupported inline scaling must surface a terminal business error")
		require.ErrorIs(t, err, domain.ErrNumscriptScalingUnsupported,
			"the surfaced cause identifies unsupported scaling")
		require.Nil(t, order.GetTechnical().GetPreparationReadJournal())

		keyed := scriptOrder(testLedgerName, script)
		require.ErrorIs(t, runResolveProvenance(t, admission, []*raftcmdpb.Order{keyed}, true), domain.ErrNumscriptScalingUnsupported)
		require.Nil(t, keyed.GetTechnical().GetPreparationReadJournal())
	})

	// Contrast with the regression: a library reference with the SAME no-read
	// failure is not refused under a key. Its content is stored state, so the
	// key may hold an outcome frozen while the version was missing. The order
	// is forwarded for the FSM to re-plan, never as PRELOAD_UNAVAILABLE.
	for _, version := range []string{"1.0.0", "latest"} {
		t.Run(version+" reference no-read with key is re-planned by the FSM", func(t *testing.T) {
			t.Parallel()

			admission, _ := createTestAdmission(t, createTestStore(t))
			writeNumscriptRef(t, admission, testLedgerName, "txref", "1.0.0", missingVarScript)
			order := referenceOrder(testLedgerName, "txref", version)

			err := runResolveProvenance(t, admission, []*raftcmdpb.Order{order}, true)

			require.NoError(t, err, "a keyed reference must reach the FSM dedup gate")
			require.Equal(t, raftcmdpb.PreparationReadJournal_REPLAN, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
			require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome(),
				"a failure no state read caused would loop on PRELOAD_UNAVAILABLE")
		})
	}

	t.Run("exact reference no-read without key terminates", func(t *testing.T) {
		t.Parallel()

		admission, _ := createTestAdmission(t, createTestStore(t))
		writeNumscriptRef(t, admission, testLedgerName, "txexact", "1.0.0", missingVarScript)
		order := referenceOrder(testLedgerName, "txexact", "1.0.0")

		err := runResolveProvenance(t, admission, []*raftcmdpb.Order{order}, false)

		var businessErr *domain.BusinessError
		require.ErrorAs(t, err, &businessErr, "without a key there is no frozen outcome to replay")
		require.Nil(t, order.GetTechnical())
	})

	// An inline no-read failure is deterministic and terminates by surfacing
	// the cause whether or not a key is present — the idempotency key only matters
	// for the state-dependent and library-reference branches. This row pins that
	// key-independence: no key still terminates on the surfaced cause (the
	// numscript execution error, NOT the retryable ErrDependencyDiscoveryFailed).
	t.Run("inline no-read without key terminates on surfaced cause", func(t *testing.T) {
		t.Parallel()

		admission, _ := createTestAdmission(t, createTestStore(t))
		order := scriptOrder(testLedgerName, missingVarScript)

		err := runResolveProvenance(t, admission, []*raftcmdpb.Order{order}, false)

		var businessErr *domain.BusinessError
		require.ErrorAs(t, err, &businessErr)
		var execErr *domain.ErrNumscriptExecution
		require.ErrorAs(t, err, &execErr, "the terminal inline branch surfaces the real numscript cause")
		var discoveryErr *domain.ErrDependencyDiscoveryFailed
		require.NotErrorAs(t, err, &discoveryErr, "an inline no-read failure is never the retryable ErrDependencyDiscoveryFailed")
		require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
	})

	t.Run("latest reference no-read without key fails fast", func(t *testing.T) {
		t.Parallel()

		admission, _ := createTestAdmission(t, createTestStore(t))
		writeNumscriptRef(t, admission, testLedgerName, "txlatestnokey", "1.0.0", missingVarScript)
		order := referenceOrder(testLedgerName, "txlatestnokey", "latest")

		err := runResolveProvenance(t, admission, []*raftcmdpb.Order{order}, false)

		var execErr *domain.ErrNumscriptExecution
		require.ErrorAs(t, err, &execErr, "without a key there is no frozen outcome to replay, so the cause surfaces")
		require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
	})

	t.Run("read-then-fail with key forwards", func(t *testing.T) {
		t.Parallel()

		admission, _ := createTestAdmission(t, createTestStore(t))
		order := scriptOrder(testLedgerName, metaAbsentScript)

		err := runResolveProvenance(t, admission, []*raftcmdpb.Order{order}, true)

		require.NoError(t, err, "a state-dependent (read-attempted) failure with a key must be forwarded")
		require.Equal(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome(),
			"resolution attempted a mutable metadata read, so with a key it forwards as PRELOAD_UNAVAILABLE")
	})

	t.Run("read-then-fail without key fails fast", func(t *testing.T) {
		t.Parallel()

		admission, _ := createTestAdmission(t, createTestStore(t))
		order := scriptOrder(testLedgerName, metaAbsentScript)

		err := runResolveProvenance(t, admission, []*raftcmdpb.Order{order}, false)

		var execErr *domain.ErrNumscriptExecution
		require.ErrorAs(t, err, &execErr, "without a key the metadata miss surfaces as the client error it is")
		require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
	})
}

// TestClassifyResolutionFailure exercises classifyResolutionFailure directly with
// synthetic causes for the decision-table rows that are impractical to trigger
// through the real-store resolution path: a recovered numscript panic and context
// cancellation. Both must stay loud (terminal *domain.BusinessError, never
// PRELOAD_UNAVAILABLE) per EN-1557 and invariant #7, regardless of the idempotency
// key — and, for cancellation, even when a mutable read was attempted (the guard
// runs before the provenance branch).
func TestClassifyResolutionFailure(t *testing.T) {
	t.Parallel()

	admission, _ := createTestAdmission(t, createTestStore(t))

	// panicCause produces a GENUINE numscript panic error the real way: a value
	// source whose Balance panics, driven through PrepareNumscriptDependencies so
	// the numscript recover path marks it. panicError is unexported and IsPanic
	// keys off it, so it cannot be fabricated in this package — it must come from
	// the real path.
	panicCause := func(t *testing.T) error {
		t.Helper()

		ctrl := gomock.NewController(t)
		source := numscriptmock.NewMockValueSource(ctrl)
		source.EXPECT().Balance(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
			func(string, string, string) (*big.Int, error) { panic("boom: numscript store panic") })
		source.EXPECT().Metadata(gomock.Any(), gomock.Any()).AnyTimes().Return("", false, nil)

		_, err := numscript.PrepareNumscriptDependencies(
			admission.numscriptCache,
			`vars {
	monetary $x = balance(@a, USD)
}
send $x (
	source = @a
	destination = @b
)`,
			nil, testLedgerName, source, false, &domain.PreparationReadJournal{},
		)
		require.Error(t, err)
		require.True(t, numscript.IsPanic(err), "the driven cause must be a recovered numscript panic")

		return err
	}

	t.Run("panic stays loud regardless of idempotency key", func(t *testing.T) {
		t.Parallel()

		for _, hasKey := range []bool{true, false} {
			cause := panicCause(t)
			order := scriptOrder(testLedgerName, "")

			forwarded, err := admission.classifyResolutionFailure(order, cause, false, hasKey)

			require.False(t, forwarded, "a panic must never be forwarded (hasKey=%v)", hasKey)
			var businessErr *domain.BusinessError
			require.ErrorAs(t, err, &businessErr)
			require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome(),
				"a panic must never be softened to PRELOAD_UNAVAILABLE — invariant #7 (hasKey=%v)", hasKey)
		}
	})

	t.Run("panic and cancellation are never forwarded for the FSM to skip", func(t *testing.T) {
		t.Parallel()

		require.True(t, planningFailureIsTerminal(panicCause(t)))
		require.True(t, planningFailureIsTerminal(&numscript.DependencyResolutionError{Cause: context.Canceled}))
		require.False(t, planningFailureIsTerminal(&numscript.DependencyResolutionError{Cause: errors.New("account deleted")}))
	})

	t.Run("cancellation stays loud even with read attempted and key", func(t *testing.T) {
		t.Parallel()

		for _, ctxErr := range []error{context.Canceled, context.DeadlineExceeded} {
			// refIsLatest=true, MutableReadAttempted=true and hasIdempotencyKey=true
			// would forward via the provenance branch — but the cancellation guard
			// runs first and must terminate loudly instead.
			cause := &numscript.DependencyResolutionError{Cause: ctxErr, MutableReadAttempted: true}
			order := scriptOrder(testLedgerName, "")

			forwarded, err := admission.classifyResolutionFailure(order, cause, true, true)

			require.False(t, forwarded, "cancellation must not forward even with a read attempted + key (%v)", ctxErr)
			var businessErr *domain.BusinessError
			require.ErrorAs(t, err, &businessErr)
			require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome(),
				"a cancellation must never be softened to PRELOAD_UNAVAILABLE (%v)", ctxErr)
		}
	})

	t.Run("freezable validation surfaces the sentinel", func(t *testing.T) {
		t.Parallel()

		sentinel := domain.ErrEmptyTransaction
		cause := &numscript.DependencyResolutionError{Cause: sentinel, MutableReadAttempted: false}
		order := scriptOrder(testLedgerName, "")

		forwarded, err := admission.classifyResolutionFailure(order, cause, false, true)

		require.False(t, forwarded)
		var businessErr *domain.BusinessError
		require.ErrorAs(t, err, &businessErr)
		require.Equal(t, sentinel, businessErr.Err,
			"a freezable validation failure surfaces the real sentinel, not the generic discovery error")
		require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
	})

	t.Run("freezable failure with key is returned whatever the selector", func(t *testing.T) {
		t.Parallel()

		// The classifier never marks a failure no state read caused. Whether
		// admission answers it or forwards it for the FSM to re-plan is the
		// caller's call, which knows if the script is a library reference.
		for _, refIsLatest := range []bool{false, true} {
			cause := &numscript.DependencyResolutionError{Cause: domain.ErrEmptyTransaction, MutableReadAttempted: false}
			order := scriptOrder(testLedgerName, "")

			forwarded, err := admission.classifyResolutionFailure(order, cause, refIsLatest, true)

			require.False(t, forwarded)
			require.ErrorIs(t, err, domain.ErrEmptyTransaction)
			require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
		}
	})

	t.Run("execution failure after a mutable read", func(t *testing.T) {
		t.Parallel()

		// A meta()/balance()-sourced value may be valid again by the time a keyed
		// retry arrives, and the key's original attempt may have succeeded, so the
		// FSM must get the chance to replay it. Without a key, or without a
		// mutable read, the failure is final.
		for _, tc := range []struct {
			name         string
			mutableRead  bool
			hasKey       bool
			wantForwards bool
		}{
			{name: "read and key forwards", mutableRead: true, hasKey: true, wantForwards: true},
			{name: "read without key terminates", mutableRead: true, hasKey: false},
			{name: "no read with key terminates", mutableRead: false, hasKey: true},
		} {
			execErr := &domain.ErrNumscriptExecution{Detail: "metadata not found"}
			cause := &numscript.DependencyResolutionError{Cause: execErr, MutableReadAttempted: tc.mutableRead}
			order := scriptOrder(testLedgerName, "")

			forwarded, err := admission.classifyResolutionFailure(order, cause, false, tc.hasKey)

			require.Equal(t, tc.wantForwards, forwarded, tc.name)
			require.Equal(t, tc.wantForwards, order.GetTechnical().GetPreparationReadJournal().GetOutcome() == raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, tc.name)

			if tc.wantForwards {
				require.NoError(t, err, tc.name)

				continue
			}

			var businessErr *domain.BusinessError
			require.ErrorAs(t, err, &businessErr, tc.name)
			require.Equal(t, domain.ErrReasonNumscriptExecutionError, businessErr.Err.Reason(), tc.name)
		}
	})

	t.Run("freezable latest ref without key still terminates", func(t *testing.T) {
		t.Parallel()

		// Without a key there is no frozen outcome to preserve, so a `latest` ref
		// keeps the precise terminal error rather than forwarding.
		cause := &numscript.DependencyResolutionError{Cause: domain.ErrEmptyTransaction, MutableReadAttempted: false}
		order := scriptOrder(testLedgerName, "")

		forwarded, err := admission.classifyResolutionFailure(order, cause, true, false)

		require.False(t, forwarded)
		var businessErr *domain.BusinessError
		require.ErrorAs(t, err, &businessErr)
		require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
	})
}
