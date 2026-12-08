package processing

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// TestMatchOrderSkip_RequiresNonEmptyWhitelist pins the contract that an
// order without skippable_reasons never gets its failure converted to a skip —
// the historical zero-cost path stays intact for callers that did not opt in.
func TestMatchOrderSkip_RequiresNonEmptyWhitelist(t *testing.T) {
	t.Parallel()

	order := &raftcmdpb.Order{}
	err := &domain.ErrTransactionReferenceConflict{Ledger: "L", Reference: "ref-1"}

	payload, matched := matchOrderSkip(order, err)
	require.False(t, matched)
	require.Nil(t, payload)
}

// TestMatchOrderSkip_AllowsListedReason validates the success path: a reason
// the order explicitly authorised converts the failure into an
// OrderSkippedLog carrying the validated reason, code, and typed details
// from FailureFactsOf(err). Clients can correlate through its rendered facts.
func TestMatchOrderSkip_AllowsListedReason(t *testing.T) {
	t.Parallel()

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "L",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						SkippableReasons: []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT},
					},
				},
			},
		},
	}
	err := &domain.ErrTransactionReferenceConflict{Ledger: "L", Reference: "ref-1", ExistingTransactionID: 42}

	payload, matched := matchOrderSkip(order, err)
	require.True(t, matched)
	require.NotNil(t, payload)

	apply := payload.GetApply()
	require.NotNil(t, apply)
	require.Equal(t, "L", apply.GetLedgerName())

	skipped := apply.GetLog().GetData().GetOrderSkipped()
	require.NotNil(t, skipped)
	require.Equal(t, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT, skipped.GetReason())

	ctx := skipped.GetFacts()
	require.Equal(t, "L", ctx["ledger"])
	require.Equal(t, "ref-1", ctx["reference"])
	require.Equal(t, "42", ctx["existingTransactionId"])
}

// TestMatchOrderSkip_RejectsNonWhitelistedReason exercises the case where the
// order opts into skip but the actual failure is a different reason. The
// failure must propagate unchanged so the proposal still fails loudly.
func TestMatchOrderSkip_RejectsNonWhitelistedReason(t *testing.T) {
	t.Parallel()

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						SkippableReasons: []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT},
					},
				},
			},
		},
	}
	err := &domain.ErrLedgerNotFound{Name: "missing"}

	payload, matched := matchOrderSkip(order, err)
	require.False(t, matched)
	require.Nil(t, payload)
}

// TestMatchOrderSkip_RejectsKindInternal is the structural defense-in-depth
// gate: even if admission failed to strip a KindInternal reason from the
// whitelist, the FSM must refuse to convert it to a skip. Structural failures
// indicate broken invariants that callers cannot resolve by retrying.
func TestMatchOrderSkip_RejectsKindInternal(t *testing.T) {
	t.Parallel()

	internalReason := commonpb.ErrorReason_ERROR_REASON_INVALID_EXECUTION_PLAN
	require.Equal(t, ledgerproto.KindInternal, domain.KindForReason(internalReason),
		"this test assumes INVALID_EXECUTION_PLAN classifies as KindInternal")

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						SkippableReasons: []commonpb.ErrorReason{internalReason},
					},
				},
			},
		},
	}
	err := &domain.ErrInvalidExecutionPlan{Reason_: "boom"}

	payload, matched := matchOrderSkip(order, err)
	require.False(t, matched)
	require.Nil(t, payload)
}

// TestMatchOrderSkip_UnspecifiedReason — when the error's Reason() does not
// map to a known ErrorReason (escape hatch on a non-Describable), the skip
// must NOT engage. The default route is to fail loudly.
func TestMatchOrderSkip_UnspecifiedReason(t *testing.T) {
	t.Parallel()

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						SkippableReasons: []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT},
					},
				},
			},
		},
	}

	payload, matched := matchOrderSkip(order, unknownReasonErr{})
	require.False(t, matched)
	require.Nil(t, payload)
}

type unknownReasonErr struct{}

func (unknownReasonErr) Error() string { return "unknown" }
func (unknownReasonErr) Kind() ledgerproto.ErrorKind {
	return domain.KindForReason(domain.ReasonCode("THIS_IS_NOT_A_KNOWN_REASON"))
}
func (unknownReasonErr) Reason() string                           { return "THIS_IS_NOT_A_KNOWN_REASON" }
func (unknownReasonErr) FailureDetails() *commonpb.FailureDetails { return nil }

var _ domain.SerializableError = unknownReasonErr{}

// TestAssignSkipLogIDAndDate_AllocatesLogIDAndDateOnParent pins the contract
// that the skip log gets a real per-ledger Log.Id (the read-side index keys
// by it) and a date drawn from the parent Scope — never the overlay. The
// boundaries Put must flow to the PARENT (not the overlay) so the slot is
// persisted even after the overlay is dropped on rollback.
func TestAssignSkipLogIDAndDate_AllocatesLogIDAndDateOnParent(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	parent := NewMockScope(ctrl)

	boundaries := &kindStub[domain.LedgerKey, *raftcmdpb.LedgerBoundaries, raftcmdpb.LedgerBoundariesReader]{}
	boundaries.expectGet(domain.LedgerKey{Name: "L"}, (&raftcmdpb.LedgerBoundaries{NextLogId: 42}).AsReader(), nil)
	boundaries.expectPut(t, domain.LedgerKey{Name: "L"}, func(_ domain.LedgerKey, b *raftcmdpb.LedgerBoundaries) {
		require.Equal(t, uint64(43), b.GetNextLogId())
	})
	parent.EXPECT().Boundaries().Return(boundaries).AnyTimes()
	parent.EXPECT().GetDate().Return((&commonpb.Timestamp{Data: 1700}).AsReader())

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "L"},
		},
	}
	payload := wrapSkippedPayloadForOrder(order, &commonpb.OrderSkippedLog{
		Details: commonpb.MustFailureDetails("TRANSACTION_REFERENCE_CONFLICT", map[string]string{
			"ledger": "L", "reference": "ref", "existingTransactionId": "1",
		}),
	})

	require.Nil(t, assignSkipLogIDAndDate(parent, order, payload))

	ledgerLog := payload.GetApply().GetLog()
	require.Equal(t, uint64(42), ledgerLog.GetId())
	require.Equal(t, uint64(1700), ledgerLog.GetDate().GetData())
}

func TestAssignSkipLogIDAndDateRejectsExhaustedLedgerLogWithoutMutation(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	parent := NewMockScope(ctrl)
	persisted := false
	boundary := &raftcmdpb.LedgerBoundaries{NextLogId: math.MaxUint64}
	boundaries := &kindStub[domain.LedgerKey, *raftcmdpb.LedgerBoundaries, raftcmdpb.LedgerBoundariesReader]{}
	boundaries.expectGet(domain.LedgerKey{Name: "L"}, boundary.AsReader(), nil)
	boundaries.onPut(func(domain.LedgerKey, *raftcmdpb.LedgerBoundaries) { persisted = true })
	parent.EXPECT().Boundaries().Return(boundaries).AnyTimes()

	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "L"},
	}}
	payload := wrapSkippedPayloadForOrder(order, &commonpb.OrderSkippedLog{})

	err := assignSkipLogIDAndDate(parent, order, payload)
	var exhausted *domain.ErrSequenceExhausted
	require.ErrorAs(t, err, &exhausted)
	require.Equal(t, domain.SequenceCounterLedgerLogID, exhausted.Counter)
	require.Equal(t, uint64(math.MaxUint64), boundary.GetNextLogId())
	require.Zero(t, payload.GetApply().GetLog().GetId())
	require.False(t, persisted)
}

// TestAssignSkipLogIDAndDate_RefusesNonLedgerScoped surfaces a structural
// invariant violation as a typed business error rather than silently
// shipping a log with Id=0. The admission whitelist only authorises
// LedgerScoped Apply orders today.
func TestAssignSkipLogIDAndDate_RefusesNonLedgerScoped(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	parent := NewMockScope(ctrl) // no calls expected
	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_SystemScoped{
			SystemScoped: &raftcmdpb.SystemScopedOrder{},
		},
	}
	payload := wrapSkippedPayloadForOrder(order, &commonpb.OrderSkippedLog{})

	err := assignSkipLogIDAndDate(parent, order, payload)
	require.NotNil(t, err)

	var invalid *domain.ErrInvalidExecutionPlan
	require.ErrorAs(t, err, &invalid)
}

// TestAssignSkipLogIDAndDate_RefusesUnknownLedger triggers the second
// structural defense: the apply order targets a ledger the parent Scope
// does not know about (the sub-handler should have already failed with
// LedgerNotFound — reaching this branch means an invariant is broken).
func TestAssignSkipLogIDAndDate_RefusesUnknownLedger(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	parent := NewMockScope(ctrl)
	boundaries := &kindStub[domain.LedgerKey, *raftcmdpb.LedgerBoundaries, raftcmdpb.LedgerBoundariesReader]{}
	boundaries.expectGet(domain.LedgerKey{Name: "L"}, nil, domain.ErrNotFound)
	parent.EXPECT().Boundaries().Return(boundaries).AnyTimes()

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "L"},
		},
	}
	payload := wrapSkippedPayloadForOrder(order, &commonpb.OrderSkippedLog{})

	err := assignSkipLogIDAndDate(parent, order, payload)
	require.NotNil(t, err)

	var invalid *domain.ErrInvalidExecutionPlan
	require.ErrorAs(t, err, &invalid)
}
