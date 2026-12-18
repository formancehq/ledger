package processing

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// Per-order idempotency dedup/replay/conflict has moved to the FSM apply path
// (covered by internal/infra/state/idempotency_apply_test.go); ProcessOrders no
// longer performs it, so those tests were removed.

// TestComputeOrderHash_ExcludesCoverageBits pins the contract that the
// idempotency hash is computed over only the user-supplied request content —
// never CoverageBits, which admission rebuilds from the proposal-wide
// ExecutionPlan. The same logical order in a different batch (and therefore a
// different CoverageBits) MUST hash identically; otherwise the idempotency
// check would reject a legitimate retry.
func TestHashOrders_ExcludesCoverageBits(t *testing.T) {
	t.Parallel()

	base := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "L",
				Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
					CreateLedger: &raftcmdpb.CreateLedgerOrder{},
				},
			},
		},
	}
	baseHash := HashOrders([]*raftcmdpb.Order{base})

	withCoverage := &raftcmdpb.Order{
		Type:      base.GetType(),
		Technical: &raftcmdpb.OrderTechnical{CoverageBits: []byte{0b0101}},
	}
	require.Equal(t, baseHash, HashOrders([]*raftcmdpb.Order{withCoverage}),
		"CoverageBits must not change the idempotency hash")
}

func TestHashOrders_ExcludesPreparationReadJournal(t *testing.T) {
	t.Parallel()
	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "L"}},
	}
	baseline := HashOrders([]*raftcmdpb.Order{order})
	order.Technical = &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Reads: [][]byte{{1, 2, 3}}}}
	require.Equal(t, baseline, HashOrders([]*raftcmdpb.Order{order}))
}

// TestHashOrders_ExcludesPreloadUnavailable pins that the preload_unavailable
// marker (OrderTechnical) is excluded from the idempotency hash: a retry that
// admission forwards marked (discovery failed) MUST hash identically to the
// original unmarked request, or the FSM dedup could never match and replay.
func TestHashOrders_ExcludesPreloadUnavailable(t *testing.T) {
	t.Parallel()

	base := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "L",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
							CreateTransaction: &raftcmdpb.CreateTransactionOrder{
								Script: &commonpb.Script{Plain: "send [USD/2 10] (source = @a destination = @b)"},
							},
						},
					},
				},
			},
		},
	}
	baseHash := HashOrders([]*raftcmdpb.Order{base})

	marked := &raftcmdpb.Order{
		Type:      base.GetType(),
		Technical: &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE}},
	}
	require.Equal(t, baseHash, HashOrders([]*raftcmdpb.Order{marked}),
		"preload_unavailable must not change the idempotency hash")
}

// TestMarshalOrderBusinessIntent_ExcludesTechnical pins that the shared
// business-intent projection drops OrderTechnical entirely and leaves the
// input order byte-identical (no mutation leak from the nil-and-restore).
func TestMarshalOrderBusinessIntent_ExcludesTechnical(t *testing.T) {
	t.Parallel()

	base := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger-a"},
		},
	}
	withTechnical := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger-a"},
		},
		Technical: &raftcmdpb.OrderTechnical{
			CoverageBits:           []byte{0b1010_1010},
			PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE},
		},
	}

	baseBytes := MarshalOrderBusinessIntent(base, nil)
	techBytes := MarshalOrderBusinessIntent(withTechnical, nil)

	require.Equal(t, baseBytes, techBytes,
		"OrderTechnical must not appear in the business-intent bytes")
	require.NotEmpty(t, baseBytes, "business payload must still be serialized")

	// The nil-and-restore must leave the live order intact.
	require.NotNil(t, withTechnical.GetTechnical(), "Technical must be restored")
	require.Equal(t, []byte{0b1010_1010}, withTechnical.GetTechnical().GetCoverageBits())
	require.Equal(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, withTechnical.GetTechnical().GetPreparationReadJournal().GetOutcome())
}

// TestHashOrders_MatchesHashProposal pins the equivalence the integrity checker
// relies on: re-deriving a proposal's frozen hash via HashOrders (from the
// audit orders) must be byte-identical to the hot-path HashProposal.
func TestHashOrders_MatchesHashProposal(t *testing.T) {
	t.Parallel()

	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	orders := []*raftcmdpb.Order{
		{
			Type: &raftcmdpb.Order_LedgerScoped{
				LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger:  "L",
					Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
				},
			},
			Technical: &raftcmdpb.OrderTechnical{CoverageBits: []byte{0b1}},
		},
		{
			Type: &raftcmdpb.Order_LedgerScoped{
				LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "M"},
			},
		},
	}

	require.Equal(t, processor.HashProposal(&raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: orders}}}), HashOrders(orders),
		"HashOrders must be byte-identical to HashProposal so the checker re-derives the frozen hash")
}

func TestHashOrders_RevertRetryAcrossCapabilityDeclaration(t *testing.T) {
	t.Parallel()

	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{
		LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "L", Payload: &raftcmdpb.LedgerScopedOrder_Apply{
			Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
				RevertTransaction: &raftcmdpb.RevertTransactionOrder{TransactionId: 7},
			}},
		}},
	}}
	unmarked := &raftcmdpb.Proposal{
		Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{order}}}}
	marked := &raftcmdpb.Proposal{
		Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{order}}}, RequiredCapabilities: []uint32{uint32(capabilities.TransactionUpdatedAt)}}
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)
	require.Equal(t, processor.HashProposal(unmarked), processor.HashProposal(marked),
		"proposal capability declaration must not change keyed request identity")
	require.Equal(t, MarshalOrderBusinessIntent(unmarked.GetBatch().GetOrders()[0], nil), MarshalOrderBusinessIntent(marked.GetBatch().GetOrders()[0], nil))
}

func TestProcessOrders_WithoutIdempotencyKey(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectDefaultMetadataLimits(mockStore)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	now := &commonpb.Timestamp{Data: 1234567890}

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
					CreateLedger: &raftcmdpb.CreateLedgerOrder{},
				},
			},
		},
		// No idempotency key
	}

	proposal := &raftcmdpb.Proposal{
		Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: []*raftcmdpb.Order{order}}},
		Id:      1,
	}

	// No idempotency check should be made
	// Process the order normally
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, nil, domain.ErrNotFound)
	mockStore.EXPECT().GetNextLedgerID().Return(uint32(1))
	mockStore.EXPECT().IncrementNextLedgerID().Return(uint32(1))
	mockStore.EXPECT().GetDate().Return(now.AsReader())
	expectPutLedger(t, mockStore, domain.LedgerKey{Name: "test-ledger"}, nil)
	expectPutBoundaries(t, mockStore, domain.LedgerKey{Name: "test-ledger"}, nil)
	mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(100), nil)

	response, err := processor.ProcessOrders(proposal.GetBatch().GetOrders(), mockFactory(mockStore), noopSink{})
	require.NoError(t, err)
	require.NotNil(t, response)
	require.Len(t, response.Logs, 1)

	createdLog := response.Logs[0].GetCreatedLog()
	require.NotNil(t, createdLog)
	require.Equal(t, uint64(100), createdLog.GetSequence())
}

// TestCreateLedgerAndTransactInSameBatch verifies that a batch containing
// CreateLedger + CreateTransaction (on the same ledger) succeeds and that
// the transaction uses the correct LedgerID in its volume keys.
func TestCreateLedgerAndTransactInSameBatch(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectDefaultMetadataLimits(mockStore)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	now := &commonpb.Timestamp{Data: 1234567890}

	// Track the ledger info stored by CreateLedger so GetLedger can return it.
	var storedLedgerInfo *commonpb.LedgerInfo

	// Shared Ledgers stub: Get returns storedLedgerInfo (or ErrNotFound
	// before CreateLedger runs); Put captures the info written by
	// CreateLedger so the subsequent CreateTransaction order sees it.
	ledgers := setupLedgersStub(mockStore)
	ledgers.onGet(func(_ domain.LedgerKey) (commonpb.LedgerInfoReader, error) {
		if storedLedgerInfo == nil {
			return nil, domain.ErrNotFound
		}

		return storedLedgerInfo.AsReader(), nil
	})
	ledgers.onPut(func(_ domain.LedgerKey, info *commonpb.LedgerInfo) {
		storedLedgerInfo = info
	})

	mockStore.EXPECT().GetNextLedgerID().Return(uint32(1))
	mockStore.EXPECT().IncrementNextLedgerID().Return(uint32(1))
	mockStore.EXPECT().GetDate().Return(now.AsReader()).AnyTimes()

	// Boundaries: CreateLedger Puts initial boundaries, then CreateTransaction
	// Gets/Puts them. A single shared stub serves both calls; the Get hook
	// returns the stored boundaries (post-CreateLedger).
	var storedBoundaries = &raftcmdpb.LedgerBoundaries{
		NextTransactionId: 1,
		NextLogId:         1,
	}
	boundaries := setupBoundariesStub(mockStore)
	boundaries.expectGet(domain.LedgerKey{Name: "myled"}, storedBoundaries.AsReader(), nil)
	boundaries.onPut(func(_ domain.LedgerKey, b *raftcmdpb.LedgerBoundaries) {
		storedBoundaries = b
	})

	// Volume operations: keyed by ledger name ("myled" — the ledger created above).
	srcKey := domain.NewVolumeKey("myled", "world", "USD", "")
	dstKey := domain.NewVolumeKey("myled", "users:bob", "USD", "")

	zeroVol := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(0),
		Output: commonpb.NewUint256FromUint64(0),
	}

	volumes := setupVolumesStub(mockStore)
	volumes.expectGet(srcKey, zeroVol.AsReader(), nil)
	volumes.expectGet(dstKey, zeroVol.AsReader(), nil)
	mockStore.EXPECT().GetNextSequenceID().Return(uint64(1))
	expectPutTransactionState(t, mockStore, domain.TransactionKey{LedgerName: "myled", ID: 1}, nil)

	mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(1), nil)
	mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(2), nil)

	orders := []*raftcmdpb.Order{
		{Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "myled",
				Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
					CreateLedger: &raftcmdpb.CreateLedgerOrder{},
				},
			},
		}},
		{Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "myled",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
						CreateTransaction: &raftcmdpb.CreateTransactionOrder{
							Postings: []*commonpb.Posting{
								{
									Source:      "world",
									Destination: "users:bob",
									Amount:      commonpb.NewUint256FromUint64(100),
									Asset:       "USD",
								},
							},
							Force: true,
						},
					},
					},
				},
			},
		}},
	}

	response, err := processor.ProcessOrders(orders, mockFactory(mockStore), noopSink{})
	require.NoError(t, err)
	require.Len(t, response.Logs, 2)

	// Verify order 1: CreateLedger log with Id=1.
	createLog := response.Logs[0].GetCreatedLog()
	require.NotNil(t, createLog)
	require.Equal(t, uint32(1), createLog.GetPayload().GetCreateLedger().GetId())

	// Verify order 2: CreateTransaction succeeded.
	txLog := response.Logs[1].GetCreatedLog()
	require.NotNil(t, txLog)
	applyLog := txLog.GetPayload().GetApply()
	require.NotNil(t, applyLog)
	createdTx := applyLog.GetLog().GetData().GetCreatedTransaction()
	require.NotNil(t, createdTx)
	require.Equal(t, uint64(1), createdTx.GetTransaction().GetId())
}

// TestProcessOrders_OrdersResultAccumulator pins the invariant that
// OrdersResult.{MinLogSequence,MaxLogSequence,CreatedLogs} are populated
// during the single per-order pass (no second walk needed in
// applyProposal). Previously these were re-derived from the Logs slice
// by extractLogSequenceRange (sequence range) and an inline filter
// (createdLogs rebuild) — both helpers are gone.
func TestProcessOrders_OrdersResultAccumulator(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectDefaultMetadataLimits(mockStore)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	now := &commonpb.Timestamp{Data: 1}

	// Two CreateLedger orders. Sequences assigned by IncrementNextSequenceID
	// are 100 and 110 — chosen non-contiguous so the test catches a min/max
	// confusion (an off-by-one or last-wins bug on min would still match if
	// the sequences were consecutive).
	expectGetLedger(mockStore, domain.LedgerKey{Name: "ledger-a"}, nil, domain.ErrNotFound)
	mockStore.EXPECT().GetNextLedgerID().Return(uint32(1))
	mockStore.EXPECT().IncrementNextLedgerID().Return(uint32(1))
	mockStore.EXPECT().GetDate().Return(now).AnyTimes()
	expectPutLedger(t, mockStore, domain.LedgerKey{Name: "ledger-a"}, nil)
	expectPutBoundaries(t, mockStore, domain.LedgerKey{Name: "ledger-a"}, nil)
	mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(100), nil)

	expectGetLedger(mockStore, domain.LedgerKey{Name: "ledger-b"}, nil, domain.ErrNotFound)
	mockStore.EXPECT().GetNextLedgerID().Return(uint32(2))
	mockStore.EXPECT().IncrementNextLedgerID().Return(uint32(2))
	expectPutLedger(t, mockStore, domain.LedgerKey{Name: "ledger-b"}, nil)
	expectPutBoundaries(t, mockStore, domain.LedgerKey{Name: "ledger-b"}, nil)
	mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(110), nil)

	orders := []*raftcmdpb.Order{
		{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger:  "ledger-a",
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
		}}},
		{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger:  "ledger-b",
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
		}}},
	}

	response, err := processor.ProcessOrders(orders, mockFactory(mockStore), noopSink{})
	require.NoError(t, err)
	require.NotNil(t, response)
	require.Len(t, response.Logs, 2)

	// CreatedLogs accumulated alongside Logs in the same pass.
	require.Len(t, response.CreatedLogs, 2)
	require.Equal(t, uint64(100), response.CreatedLogs[0].GetSequence())
	require.Equal(t, uint64(110), response.CreatedLogs[1].GetSequence())

	// Min/Max accumulated alongside Logs in the same pass.
	require.Equal(t, uint64(100), response.MinLogSequence)
	require.Equal(t, uint64(110), response.MaxLogSequence)
}

// TestProcessOrders_SkipOnReferenceConflict pins the ProcessOrders skip
// integration glue: matchOrderSkip, assignSkipLogIDAndDate and the
// overlay-scoped rollback are individually unit-tested, but the
// interleaving that ties them into a full skip cycle only surfaced under
// e2e. This test drives the full unit-level path: a duplicate reference
// triggers ErrTransactionReferenceConflict from processCreateTransaction,
// ProcessOrders converts it into an OrderSkippedLog, allocates its log
// id/date on the PARENT scope (not the overlay — the overlay is
// discarded), and stamps a sequence id from IncrementNextSequenceID.
func TestProcessOrders_SkipOnReferenceConflict(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectDefaultMetadataLimits(mockStore)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	now := &commonpb.Timestamp{Data: 1234567890}
	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 1, NextLogId: 42}

	// Existing reference: the audit-bound claim recorded by an earlier
	// successful CreateTransaction. Its presence is the condition the
	// sub-processor detects to raise ErrTransactionReferenceConflict, and
	// its ExistingTransactionID surfaces on the skip's context so
	// callers can correlate without a follow-up read.
	existingRef := &commonpb.TransactionReferenceValue{TransactionId: 7}

	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&commonpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()
	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil).AnyTimes()

	// The overlay pre-wraps every accessor at construction; register the
	// stubs even for kinds this test does not exercise so the eager
	// parent.<Kind>() calls don't fail as unexpected.
	stubs := stubsFor(mockStore)
	stubs.volumesStubFor(mockStore)
	stubs.accountMetadataStubFor(mockStore)
	stubs.transactionStatesStubFor(mockStore)
	stubs.indexesStubFor(mockStore)
	mockStore.EXPECT().LedgerMetadata().Return(&kindStub[domain.LedgerMetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader]{}).AnyTimes()
	mockStore.EXPECT().PreparedQueries().Return(&kindStub[domain.PreparedQueryKey, *commonpb.PreparedQuery, commonpb.PreparedQueryReader]{}).AnyTimes()

	trStub, _ := stubs.transactionReferencesStubFor(mockStore)
	trStub.expectGet(domain.TransactionReferenceKey{LedgerName: "test-ledger", Reference: "ref-x"}, existingRef.AsReader(), nil)

	// assignSkipLogIDAndDate reads GetDate() for the skip log's Date and
	// bumps Boundaries.NextLogId on the parent — the boundary Put MUST
	// hit the parent (not the discarded overlay) so the ledger-local log
	// id sequence is preserved across the skip.
	mockStore.EXPECT().GetDate().Return(now.AsReader())
	var putBoundaries *raftcmdpb.LedgerBoundaries
	expectPutBoundaries(t, mockStore, domain.LedgerKey{Name: "test-ledger"}, nil, func(_ string, b *raftcmdpb.LedgerBoundaries) {
		putBoundaries = b
	})

	// Global proposal-level sequence ID for the skip log.
	mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(100), nil)

	order := &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
							CreateTransaction: &raftcmdpb.CreateTransactionOrder{
								Postings: []*commonpb.Posting{{
									Source:      "bank",
									Destination: "users:123",
									Amount:      commonpb.NewUint256FromUint64(100),
									Asset:       "USD",
								}},
								Reference: "ref-x",
							},
						},
						SkippableReasons: []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT},
					},
				},
			},
		},
	}

	sink := NewMockSignalSink(ctrl)
	sink.EXPECT().CompleteOrder(mockStore, order, gomock.Any(), gomock.Nil()).DoAndReturn(func(_ Scope, _ *raftcmdpb.Order, log *commonpb.Log, effects *AccountEffects) domain.Describable {
		require.NotNil(t, log.GetPayload().GetApply().GetLog().GetData().GetOrderSkipped())
		require.Nil(t, effects, "skipped orders must discard their account effects")

		return nil
	})
	response, err := processor.ProcessOrders([]*raftcmdpb.Order{order}, mockFactory(mockStore), sink)
	require.NoError(t, err, "skip-tolerant order must not surface the whitelisted failure")
	require.NotNil(t, response)

	require.Len(t, response.CreatedLogs, 1, "the skip cycle must emit exactly one log")
	require.Equal(t, uint64(100), response.CreatedLogs[0].GetSequence(), "the skip log must carry the sequence id from IncrementNextSequenceID")

	require.Len(t, response.Logs, 1)
	created := response.Logs[0].GetCreatedLog()
	require.NotNil(t, created, "skip log must be materialised as CreatedLog (not a reference)")

	apply := created.GetPayload().GetApply()
	require.NotNil(t, apply)
	require.Equal(t, "test-ledger", apply.GetLedgerName())
	require.Equal(t, uint64(42), apply.GetLog().GetId(), "the skip log must consume the parent's NextLogId slot")
	require.NotNil(t, apply.GetLog().GetDate(), "the skip log must carry a Date stamped from the parent Scope")

	skipped := apply.GetLog().GetData().GetOrderSkipped()
	require.NotNil(t, skipped, "the log payload must be OrderSkipped, not the failed CreateTransaction")
	require.Equal(t, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT, skipped.GetReason())
	require.Equal(t, "test-ledger", skipped.GetFacts()["ledger"])
	require.Equal(t, "ref-x", skipped.GetFacts()["reference"])

	// Parent boundary Put must reflect the incremented slot: the skip
	// consumed log id 42, next slot is 43.
	require.NotNil(t, putBoundaries)
	require.Equal(t, uint64(43), putBoundaries.GetNextLogId(), "parent NextLogId must advance past the skip")

	require.Equal(t, uint64(100), response.MinLogSequence)
	require.Equal(t, uint64(100), response.MaxLogSequence)
}

// TestProcessOrders_OrdersResultEmpty asserts the empty-batch sentinel:
// no orders → empty CreatedLogs, MinLogSequence == MaxLogSequence == 0.
// The AppliedProposal sync skips entries with MaxLogSequence == 0
// (cf. appliedProposalSync.advance), so the zero value is load-bearing.
func TestProcessOrders_OrdersResultEmpty(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectDefaultMetadataLimits(mockStore)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	response, err := processor.ProcessOrders(nil, mockFactory(mockStore), noopSink{})
	require.NoError(t, err)
	require.NotNil(t, response)
	require.Empty(t, response.Logs)
	require.Empty(t, response.CreatedLogs)
	require.Equal(t, uint64(0), response.MinLogSequence)
	require.Equal(t, uint64(0), response.MaxLogSequence)
}

// TestProcessOrders_MirrorReplayEmitsNoLog pins the EN-1550 no-log outcome at
// the batch level: an idempotent mirror replay (v2LogId <= LastMirrorV2LogId)
// returns (nil, nil) from processMirrorIngest, so ProcessOrders must NOT consume
// a sequence id, NOT append a degenerate Log{Payload:nil}, and NOT record a
// CreatedLog — the per-order slot stays nil (skipped by WriteSet.Merge exactly
// like an idempotency-replay ReferenceSequence). Without the guard, replaying an
// already-applied source log would re-force its postings and double balances
// (#1581). The sink is asserted to receive zero Absorb calls.
func TestProcessOrders_MirrorReplayEmitsNoLog(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectDefaultMetadataLimits(mockStore)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	// v2LogId 7 already applied.
	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 43, NextLogId: 5, LastMirrorV2LogId: 7}
	ledgerInfo := &commonpb.LedgerInfo{Name: "mirror-ledger", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR}

	expectGetLedger(mockStore, domain.LedgerKey{Name: "mirror-ledger"}, ledgerInfo.AsReader(), nil).AnyTimes()
	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "mirror-ledger"}, boundaries.AsReader(), nil).AnyTimes()

	// A no-op must consume no proposal-level sequence id: IncrementNextSequenceID
	// is registered with Times(0) so any call fails the test.
	mockStore.EXPECT().IncrementNextSequenceID().Times(0)

	// A replay of v2LogId 7 (already applied) followed by an even older one (5).
	orders := []*raftcmdpb.Order{
		mirrorCreatedTxOrder("mirror-ledger", 7, 42),
		mirrorCreatedTxOrder("mirror-ledger", 5, 41),
	}

	sink := &countingSink{}
	response, err := processor.ProcessOrders(orders, mockFactory(mockStore), sink)
	require.NoError(t, err)
	require.NotNil(t, response)

	// Two order slots exist (index alignment preserved) but both are nil — no
	// log produced for either replay.
	require.Len(t, response.Logs, 2)
	require.Nil(t, response.Logs[0].GetCreatedLog())
	require.Nil(t, response.Logs[1].GetCreatedLog())

	// No CreatedLogs, no sequence range, no sink absorb.
	require.Empty(t, response.CreatedLogs)
	require.Equal(t, uint64(0), response.MinLogSequence)
	require.Equal(t, uint64(0), response.MaxLogSequence)
	require.Equal(t, 0, sink.count)
}

// countingSink records how many (order, log) pairs it absorbed so a test can
// assert a no-log order never reaches the sink.
type countingSink struct{ count int }

func (s *countingSink) CompleteOrder(_ Scope, _ *raftcmdpb.Order, _ *commonpb.Log, _ *AccountEffects) domain.Describable {
	s.count++

	return nil
}

func TestProcessOrder_RejectsInvalidPreparationJournalOutcome(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		journal *raftcmdpb.PreparationReadJournal
		reason  string
	}{
		{
			name:    "unknown outcome",
			journal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_Outcome(99)},
			reason:  "unknown preparation journal outcome",
		},
		{
			name:    "gap with reads",
			journal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, Reads: [][]byte{{1}}},
			reason:  "preload-unavailable journal carries preparation reads",
		},
		{
			name:    "gap with expected outputs",
			journal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, ExpectedOutputs: [][]byte{{1}}},
			reason:  "preload-unavailable journal carries expected outputs",
		},
		{
			name:    "re-plan without script",
			journal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_REPLAN},
			reason:  "only scripted orders can request re-planning",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			processor, err := NewRequestProcessor(nil, 16)
			require.NoError(t, err)
			order := &raftcmdpb.Order{Technical: &raftcmdpb.OrderTechnical{PreparationReadJournal: tc.journal}}
			scope := NewMockScope(gomock.NewController(t))
			_, failure := processor.ProcessOrder(order, scope)
			var invalid *domain.ErrInvalidExecutionPlan
			require.ErrorAs(t, failure, &invalid)
			require.Equal(t, tc.reason, invalid.Reason_)
		})
	}
}

// TestProcessOrders_PreloadUnavailableFailsInSequence pins that a forwarded
// (preload_unavailable) order fails the batch at its own position: the orders
// before it execute, so their definitive rejection would win, and the forwarded
// order itself never reaches a scope.
func TestProcessOrders_PreloadUnavailableFailsInSequence(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectDefaultMetadataLimits(mockStore)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	createLedger := func(name string) *raftcmdpb.Order {
		return &raftcmdpb.Order{
			Type: &raftcmdpb.Order_LedgerScoped{
				LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger:  name,
					Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
				},
			},
		}
	}
	forwarded := createLedger("never-prepared")
	forwarded.Technical = &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE}}

	// Only the first order touches the scope; the strict mock rejects any
	// read of "never-prepared".
	expectGetLedger(mockStore, domain.LedgerKey{Name: "prepared"}, nil, domain.ErrNotFound)
	mockStore.EXPECT().GetNextLedgerID().Return(uint32(1))
	mockStore.EXPECT().IncrementNextLedgerID().Return(uint32(1))
	mockStore.EXPECT().GetDate().Return((&commonpb.Timestamp{Data: 1234567890}).AsReader())
	expectPutLedger(t, mockStore, domain.LedgerKey{Name: "prepared"}, nil)
	expectPutBoundaries(t, mockStore, domain.LedgerKey{Name: "prepared"}, nil)
	mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(100), nil)

	response, err := processor.ProcessOrders([]*raftcmdpb.Order{createLedger("prepared"), forwarded}, mockFactory(mockStore), noopSink{})
	require.ErrorIs(t, err, domain.ErrPreloadUnavailable)
	require.Nil(t, response)
}

// TestProcessOrders_PreloadUnavailableChecksReferenceFirst pins what a
// forwarded order that whitelists TRANSACTION_REFERENCE_CONFLICT does at its
// position: a conflicting reference skips it, an absent one fails the batch
// with PRELOAD_UNAVAILABLE. The strict mock rejects any read past the
// reference check, so the unplanned script is never resolved.
func TestProcessOrders_PreloadUnavailableChecksReferenceFirst(t *testing.T) {
	t.Parallel()

	refKey := domain.TransactionReferenceKey{LedgerName: "test-ledger", Reference: "ref-x"}
	forwarded := func(reasons ...commonpb.ErrorReason) *raftcmdpb.Order {
		return &raftcmdpb.Order{
			Technical: &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE}},
			Type: &raftcmdpb.Order_LedgerScoped{
				LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger: "test-ledger",
					Payload: &raftcmdpb.LedgerScopedOrder_Apply{
						Apply: &raftcmdpb.LedgerApplyOrder{
							SkippableReasons: reasons,
							Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
								CreateTransaction: &raftcmdpb.CreateTransactionOrder{
									NumscriptReference: &raftcmdpb.NumscriptReference{Name: "ns", Version: "1.0.0"},
									Reference:          "ref-x",
								},
							},
						},
					},
				},
			},
		}
	}
	setup := func(t *testing.T) (*MockScope, *kindStub[domain.TransactionReferenceKey, *commonpb.TransactionReferenceValue, commonpb.TransactionReferenceValueReader]) {
		t.Helper()

		mockStore := NewMockScope(gomock.NewController(t))
		expectDefaultMetadataLimits(mockStore)
		boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 1, NextLogId: 42}
		expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&commonpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()
		expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil).AnyTimes()

		stubs := stubsFor(mockStore)
		stubs.volumesStubFor(mockStore)
		stubs.accountMetadataStubFor(mockStore)
		stubs.transactionStatesStubFor(mockStore)
		stubs.indexesStubFor(mockStore)
		mockStore.EXPECT().LedgerMetadata().Return(&kindStub[domain.LedgerMetadataKey, *commonpb.MetadataValue, commonpb.MetadataValueReader]{}).AnyTimes()
		mockStore.EXPECT().PreparedQueries().Return(&kindStub[domain.PreparedQueryKey, *commonpb.PreparedQuery, commonpb.PreparedQueryReader]{}).AnyTimes()
		trStub, _ := stubs.transactionReferencesStubFor(mockStore)

		return mockStore, trStub
	}

	t.Run("conflicting reference skips the order", func(t *testing.T) {
		t.Parallel()

		mockStore, trStub := setup(t)
		trStub.expectGet(refKey, (&commonpb.TransactionReferenceValue{TransactionId: 7}).AsReader(), nil)
		mockStore.EXPECT().GetDate().Return((&commonpb.Timestamp{Data: 1234567890}).AsReader())
		expectPutBoundaries(t, mockStore, domain.LedgerKey{Name: "test-ledger"}, nil)
		mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(100), nil)

		processor, err := NewRequestProcessor(nil, 0)
		require.NoError(t, err)
		response, err := processor.ProcessOrders(
			[]*raftcmdpb.Order{forwarded(commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT)},
			mockFactory(mockStore), noopSink{})
		require.NoError(t, err)
		require.Len(t, response.Logs, 1)
		skipped := response.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
		require.Equal(t, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT, skipped.GetReason())
	})

	for name, reasons := range map[string][]commonpb.ErrorReason{
		"absent reference fails the batch": {commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT},
		"the failure itself is never skipped": {
			commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT,
			commonpb.ErrorReason_ERROR_REASON_PRELOAD_UNAVAILABLE,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			mockStore, trStub := setup(t)
			trStub.expectGet(refKey, nil, domain.ErrNotFound)

			processor, err := NewRequestProcessor(nil, 0)
			require.NoError(t, err)
			response, err := processor.ProcessOrders([]*raftcmdpb.Order{forwarded(reasons...)}, mockFactory(mockStore), noopSink{})
			require.ErrorIs(t, err, domain.ErrPreloadUnavailable)
			require.Nil(t, response)
		})
	}
}

// TestProcessOrders_PreloadUnavailableIsNeverSkipped pins that a
// skippable_reasons whitelist naming PRELOAD_UNAVAILABLE does not turn a
// forwarded order into a skip log: the order was never prepared, so there is
// no executed outcome to skip over. Without a transaction reference the order
// never reaches a scope.
func TestProcessOrders_PreloadUnavailableIsNeverSkipped(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectDefaultMetadataLimits(mockStore)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	order := &raftcmdpb.Order{
		Technical: &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Outcome: raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE}},
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "L",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						SkippableReasons: []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_PRELOAD_UNAVAILABLE},
						Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
							CreateTransaction: &raftcmdpb.CreateTransactionOrder{
								Script: &commonpb.Script{Plain: "send [USD/2 10] (source = @a destination = @b)"},
							},
						},
					},
				},
			},
		},
	}

	response, err := processor.ProcessOrders([]*raftcmdpb.Order{order}, mockFactory(mockStore), noopSink{})
	require.ErrorIs(t, err, domain.ErrPreloadUnavailable)
	require.Nil(t, response)
}

// Completion failures abort the batch before a later order executes. The exact
// order scope and log must reach the required sink contract.
func TestProcessOrdersCompletionFailureAbortsBatch(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	scope := metadataCommandScope(t, ctrl)
	sink := NewMockSignalSink(ctrl)
	order := metadataScriptOrder(t, `set_tx_meta("k", "v")`)
	sink.EXPECT().CompleteOrder(scope, order, gomock.Any(), gomock.Any()).DoAndReturn(func(gotScope Scope, gotOrder *raftcmdpb.Order, log *commonpb.Log, effects *AccountEffects) domain.Describable {
		require.Same(t, scope, gotScope)
		require.Same(t, order, gotOrder)
		require.NotNil(t, log.GetPayload().GetApply())

		return domain.ErrPreloadUnavailable
	})
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)
	result, procErr := processor.ProcessOrders([]*raftcmdpb.Order{order, order}, mockFactory(scope), sink)
	require.Nil(t, result)
	require.ErrorIs(t, procErr, domain.ErrPreloadUnavailable)
}
