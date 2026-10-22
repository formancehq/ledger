package processing

import (
	commonpb "github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestProcessRevertTransactionRejectsExhaustedIDBeforeWrites(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: math.MaxUint64}
	txKey := domain.TransactionKey{LedgerName: "test-ledger", ID: 3}
	mockStore.EXPECT().GetReverted(txKey).Return(false, nil)

	targetPostings := []*ledgerpb.Posting{{
		Source: "world", Destination: "users:001", Amount: ledgerpb.NewUint256FromUint64(1), Asset: "USD",
	}}
	expectGetTransactionState(mockStore, txKey, (&commonpb.TransactionState{Postings: targetPostings}).AsReader(), nil)

	payload, err := processRevertTransaction(
		"test-ledger",
		&raftcmdpb.RevertTransactionOrder{TransactionId: 3},
		&Context{
			Scope:              mockStore,
			Boundaries:         boundaries,
			LedgerInfo:         (&ledgerpb.LedgerInfo{}).AsReader(),
			RevertTargetDigest: domain.RevertTargetDigest(targetPostings, true),
		},
	)
	require.Nil(t, payload)
	var exhausted *domain.ErrSequenceExhausted
	require.ErrorAs(t, err, &exhausted)
	require.Equal(t, domain.SequenceCounterTransactionID, exhausted.Counter)
	require.Equal(t, uint64(math.MaxUint64), boundaries.GetNextTransactionId())
}

func TestProcessRevertTransaction_Success(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	now := &ledgerpb.Timestamp{Data: 1234567890}
	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 5, NextLogId: 10}

	txKey := domain.TransactionKey{LedgerName: "test-ledger", ID: 3}

	// Source had balance: input=1000, output=0
	sourceVol := &raftcmdpb.VolumePair{
		Input:  ledgerpb.NewUint256FromUint64(1000),
		Output: ledgerpb.NewUint256FromUint64(0),
	}
	destVol := &raftcmdpb.VolumePair{
		Input:  ledgerpb.NewUint256FromUint64(100),
		Output: ledgerpb.NewUint256FromUint64(0),
	}

	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&ledgerpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()
	mockStore.EXPECT().GetReverted(txKey).Return(false, nil)
	mockStore.EXPECT().GetDate().Return(now.AsReader()).AnyTimes()

	// Reversed posting: destination becomes source, source becomes destination
	// Original: bank -> users:123 for 100 USD
	// Revert:   users:123 -> bank for 100 USD
	expectGetVolume(mockStore, domain.NewVolumeKey("test-ledger", "users:123", "USD", ""), sourceVol.AsReader(), nil)
	expectPutVolume(t, mockStore, domain.NewVolumeKey("test-ledger", "users:123", "USD", ""), nil)
	expectGetVolume(mockStore, domain.NewVolumeKey("test-ledger", "bank", "USD", ""), destVol.AsReader(), nil)
	expectPutVolume(t, mockStore, domain.NewVolumeKey("test-ledger", "bank", "USD", ""), nil)

	mockStore.EXPECT().PutReverted(txKey, true)

	// Processor reads the original transaction state (postings included), builds
	// the reversed postings from it, then records the reversion on it: the
	// compensating transaction id and the effective time it was reverted.
	expectGetTransactionState(mockStore, txKey, (&commonpb.TransactionState{
		CreatedByLog: 42,
		Postings:     revertTestTargetPostings(),
	}).AsReader(), nil)
	expectPutTransactionState(t, mockStore, txKey, nil, func(_ domain.TransactionKey, st *commonpb.TransactionState) {
		require.Equal(t, uint64(5), st.GetRevertedByTransaction())
		require.Equal(t, now, st.GetRevertedAt())
	})

	// Processor stores the new revert transaction state, back-linked to the original.
	mockStore.EXPECT().GetNextSequenceID().Return(uint64(50))
	expectPutTransactionState(t, mockStore, domain.TransactionKey{LedgerName: "test-ledger", ID: 5}, nil, func(_ domain.TransactionKey, st *commonpb.TransactionState) {
		require.Equal(t, uint64(3), st.GetRevertsTransaction())
	})
	expectPutBoundaries(t, mockStore, domain.LedgerKey{Name: "test-ledger"}, nil, func(_ string, persisted *raftcmdpb.LedgerBoundaries) {
		require.Equal(t, uint64(6), persisted.GetNextTransactionId())
	})

	order := &raftcmdpb.Order{
		Technical: revertOrderTechnical(),
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
						RevertTransaction: &raftcmdpb.RevertTransactionOrder{
							TransactionId: 3,
						},
					},
					},
				},
			},
		},
	}

	result, err := processor.ProcessOrder(order, mockStore)
	require.NoError(t, err)
	require.NotNil(t, result)

	applyLog := result.GetApply()
	require.NotNil(t, applyLog)

	revertedTx := applyLog.GetLog().GetData().GetRevertedTransaction()
	require.NotNil(t, revertedTx)
	require.Equal(t, uint64(3), revertedTx.GetRevertedTransactionId())
	require.Equal(t, uint64(5), revertedTx.GetRevertTransaction().GetId())
	require.Len(t, revertedTx.GetRevertTransaction().GetPostings(), 1)

	// Verify posting is reversed
	posting := revertedTx.GetRevertTransaction().GetPostings()[0]
	require.Equal(t, "users:123", posting.GetSource())
	require.Equal(t, "bank", posting.GetDestination())

	// Without at_effective_date, the revert is stamped with the current FSM date.
	require.Equal(t, now, revertedTx.GetRevertTransaction().GetTimestamp())

	// The compensating transaction back-links to the transaction it reverts.
	require.Equal(t, uint64(3), revertedTx.GetRevertTransaction().GetRevertsTransaction())
}

func TestProcessRevertTransaction_ChainedPostingOrder(t *testing.T) {
	t.Parallel()

	postings := []*commonpb.Posting{
		{Source: "world", Destination: "A", Amount: commonpb.NewUint256FromUint64(10), Asset: "USD"},
		{Source: "A", Destination: "B", Amount: commonpb.NewUint256FromUint64(10), Asset: "USD"},
	}
	for _, tc := range []struct {
		name, expectedSource string
		marked, force, spent bool
		wantFailure          bool
	}{
		{name: "new order restores chain", marked: true, expectedSource: "B"},
		{name: "spent destination still fails", marked: true, spent: true, wantFailure: true},
		{name: "historical order replays in original order", force: true, expectedSource: "A"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			store := NewMockScope(ctrl)
			key := domain.TransactionKey{LedgerName: "L", ID: 1}
			store.EXPECT().GetReverted(key).Return(false, nil)
			expectGetTransactionState(store, key, (&commonpb.TransactionState{Postings: postings, Timestamp: &commonpb.Timestamp{Data: 1}}).AsReader(), nil)

			volumes := map[string]*raftcmdpb.VolumePair{
				"world": {Input: commonpb.NewUint256FromUint64(0), Output: commonpb.NewUint256FromUint64(0)},
				"A":     {Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(10)},
				"B":     {Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(0)},
			}
			if tc.spent {
				volumes["B"].Output = commonpb.NewUint256FromUint64(10)
			}
			stub := setupVolumesStub(store)
			stub.onGet(func(k domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
				return volumes[k.AccountKey.Account].AsReader(), nil
			})
			stub.onPut(func(k domain.VolumeKey, v *raftcmdpb.VolumePair) {
				volumes[k.Account] = v
			})

			if !tc.wantFailure {
				store.EXPECT().PutReverted(key, true)
				store.EXPECT().GetDate().Return((&commonpb.Timestamp{Data: 2}).AsReader()).AnyTimes()
				store.EXPECT().GetNextSequenceID().Return(uint64(2))
				expectPutTransactionState(t, store, key, nil)
				expectPutTransactionState(t, store, domain.TransactionKey{LedgerName: "L", ID: 2}, nil)
			}
			committed := &raftcmdpb.RevertTransactionOrder{
				TransactionId: 1, Force: tc.force,
			}
			encoded, encodeErr := committed.MarshalVT()
			require.NoError(t, encodeErr)
			decoded := new(raftcmdpb.RevertTransactionOrder)
			require.NoError(t, decoded.UnmarshalVT(encoded))
			payload, err := processRevertTransaction("L", decoded, &Context{
				requiredCapabilities: func() []uint32 {
					if tc.marked {
						return []uint32{uint32(capabilities.RevertReversePostingOrder)}
					}

					return nil
				}(),
				Scope: store, Boundaries: &raftcmdpb.LedgerBoundaries{NextTransactionId: 2},
				LedgerInfo:         (&commonpb.LedgerInfo{}).AsReader(),
				RevertTargetDigest: domain.RevertTargetDigest(postings, true),
			})
			if tc.wantFailure {
				var insufficient *domain.ErrInsufficientFunds
				require.ErrorAs(t, err, &insufficient)
				require.Equal(t, "B", insufficient.Account)
				require.Nil(t, payload)

				return
			}
			require.Nil(t, err)
			reverted := payload.GetRevertedTransaction().GetRevertTransaction()
			require.Equal(t, tc.expectedSource, reverted.GetPostings()[0].GetSource())
			if tc.marked {
				require.Equal(t, "0", volumes["A"].GetInput().ToBigInt().Sub(volumes["A"].GetInput().ToBigInt(), volumes["A"].GetOutput().ToBigInt()).String())
				require.Equal(t, volumes["B"].GetInput().ToBigInt().String(), volumes["B"].GetOutput().ToBigInt().String())
			}
		})
	}
}

func TestProcessRevertTransaction_AtEffectiveDate(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	now := &ledgerpb.Timestamp{Data: 9_000_000_000}
	originalTimestamp := &ledgerpb.Timestamp{Data: 1_000_000_000}
	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 5, NextLogId: 10}

	txKey := domain.TransactionKey{LedgerName: "test-ledger", ID: 3}

	sourceVol := &raftcmdpb.VolumePair{Input: ledgerpb.NewUint256FromUint64(1000), Output: ledgerpb.NewUint256FromUint64(0)}
	destVol := &raftcmdpb.VolumePair{Input: ledgerpb.NewUint256FromUint64(100), Output: ledgerpb.NewUint256FromUint64(0)}

	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&ledgerpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()
	mockStore.EXPECT().GetReverted(txKey).Return(false, nil)
	mockStore.EXPECT().GetDate().Return(now.AsReader()).AnyTimes()

	expectGetVolume(mockStore, domain.NewVolumeKey("test-ledger", "users:123", "USD", ""), sourceVol.AsReader(), nil)
	expectPutVolume(t, mockStore, domain.NewVolumeKey("test-ledger", "users:123", "USD", ""), nil)
	expectGetVolume(mockStore, domain.NewVolumeKey("test-ledger", "bank", "USD", ""), destVol.AsReader(), nil)
	expectPutVolume(t, mockStore, domain.NewVolumeKey("test-ledger", "bank", "USD", ""), nil)

	mockStore.EXPECT().PutReverted(txKey, true)

	// Original transaction state carries the postings and the effective
	// timestamp populated at create time.
	expectGetTransactionState(mockStore, txKey, (&commonpb.TransactionState{
		CreatedByLog: 42,
		Timestamp:    originalTimestamp,
		Postings:     revertTestTargetPostings(),
	}).AsReader(), nil)
	expectPutTransactionState(t, mockStore, txKey, nil, func(_ domain.TransactionKey, st *commonpb.TransactionState) {
		require.Equal(t, uint64(5), st.GetRevertedByTransaction())
		require.Equal(t, originalTimestamp, st.GetRevertedAt(), "with at_effective_date reverted_at inherits the original timestamp")
	})

	mockStore.EXPECT().GetNextSequenceID().Return(uint64(50))
	expectPutTransactionState(t, mockStore, domain.TransactionKey{LedgerName: "test-ledger", ID: 5}, nil, func(_ domain.TransactionKey, st *commonpb.TransactionState) {
		require.Equal(t, uint64(3), st.GetRevertsTransaction())
	})
	expectPutBoundaries(t, mockStore, domain.LedgerKey{Name: "test-ledger"}, nil)

	order := &raftcmdpb.Order{
		Technical: revertOrderTechnical(),
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
							RevertTransaction: &raftcmdpb.RevertTransactionOrder{
								TransactionId:   3,
								AtEffectiveDate: true,
							},
						},
					},
				},
			},
		},
	}

	result, err := processor.ProcessOrder(order, mockStore)
	require.NoError(t, err)
	require.NotNil(t, result)

	revertTx := result.GetApply().GetLog().GetData().GetRevertedTransaction().GetRevertTransaction()
	require.NotNil(t, revertTx)
	require.Equal(t, originalTimestamp, revertTx.GetTimestamp(), "with at_effective_date the revert must inherit the original transaction's timestamp")
	require.NotEqual(t, now, revertTx.GetTimestamp(), "with at_effective_date the revert must NOT use the current FSM date")
	require.Equal(t, now, revertTx.GetInsertedAt(), "InsertedAt always reflects when the revert was applied")
}

func TestProcessRevertTransaction_AtEffectiveDate_MissingOriginalTimestamp(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	now := &ledgerpb.Timestamp{Data: 9_000_000_000}
	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 5, NextLogId: 10}

	txKey := domain.TransactionKey{LedgerName: "test-ledger", ID: 3}

	sourceVol := &raftcmdpb.VolumePair{Input: ledgerpb.NewUint256FromUint64(1000), Output: ledgerpb.NewUint256FromUint64(0)}
	destVol := &raftcmdpb.VolumePair{Input: ledgerpb.NewUint256FromUint64(100), Output: ledgerpb.NewUint256FromUint64(0)}

	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&ledgerpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()
	mockStore.EXPECT().GetReverted(txKey).Return(false, nil)
	mockStore.EXPECT().GetDate().Return(now.AsReader()).AnyTimes()

	expectGetVolume(mockStore, domain.NewVolumeKey("test-ledger", "users:123", "USD", ""), sourceVol.AsReader(), nil)
	expectPutVolume(t, mockStore, domain.NewVolumeKey("test-ledger", "users:123", "USD", ""), nil)
	expectGetVolume(mockStore, domain.NewVolumeKey("test-ledger", "bank", "USD", ""), destVol.AsReader(), nil)
	expectPutVolume(t, mockStore, domain.NewVolumeKey("test-ledger", "bank", "USD", ""), nil)

	mockStore.EXPECT().PutReverted(txKey, true)

	// State carries postings (so the revert proceeds past posting resolution)
	// but no Timestamp. With at_effective_date=true this must surface loudly
	// rather than silently falling back to s.GetDate(). The timestamp is
	// resolved after speculative volumes, the reverted bit and the transaction
	// boundary are staged, but before transaction states are written. The
	// proposal write set discards these speculative effects on failure.
	expectGetTransactionState(mockStore, txKey, (&commonpb.TransactionState{
		CreatedByLog: 42,
		Postings:     revertTestTargetPostings(),
	}).AsReader(), nil)

	order := &raftcmdpb.Order{
		Technical: revertOrderTechnical(),
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
							RevertTransaction: &raftcmdpb.RevertTransactionOrder{
								TransactionId:   3,
								AtEffectiveDate: true,
							},
						},
					},
				},
			},
		},
	}

	result, err := processor.ProcessOrder(order, mockStore)
	require.Error(t, err)
	require.Nil(t, result)

	var inconsistent *domain.ErrTransactionStateInconsistent
	require.ErrorAs(t, err, &inconsistent)
	require.Equal(t, uint64(3), inconsistent.TransactionID)
	require.Equal(t, "revert at_effective_date", inconsistent.Operation)
}

func TestProcessRevertTransaction_NotFound(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 5, NextLogId: 10}

	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&ledgerpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()

	order := &raftcmdpb.Order{
		Technical: revertOrderTechnical(),
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
						RevertTransaction: &raftcmdpb.RevertTransactionOrder{
							TransactionId: 99, // Beyond NextTransactionId=5
						},
					},
					},
				},
			},
		},
	}

	result, err := processor.ProcessOrder(order, mockStore)
	require.Error(t, err)
	require.Nil(t, result)

	var txNotFound *domain.ErrTransactionNotFound
	require.ErrorAs(t, err, &txNotFound)
	require.Equal(t, uint64(99), txNotFound.TransactionID)
}

func TestProcessRevertTransaction_NextTransactionIDNotFound(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 5, NextLogId: 10}

	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&ledgerpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()
	// No reverted-status or transaction-state expectations are registered: any
	// lookup after the boundary check makes gomock fail the test.

	order := &raftcmdpb.Order{
		Technical: revertOrderTechnical(),
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
						RevertTransaction: &raftcmdpb.RevertTransactionOrder{
							TransactionId: boundaries.GetNextTransactionId(),
						},
					},
					},
				},
			},
		},
	}

	result, err := processor.ProcessOrder(order, mockStore)
	require.Error(t, err)
	require.Nil(t, result)

	var txNotFound *domain.ErrTransactionNotFound
	require.ErrorAs(t, err, &txNotFound)
	require.Equal(t, boundaries.GetNextTransactionId(), txNotFound.TransactionID)
}

// An allocated tx id (below NextTransactionId, so it passes the boundary
// check) whose TransactionState is absent is an inconsistent projection, not a
// routine "not found": nothing evicts TransactionState and tx
// ids have no gaps. It must surface loudly (invariant #7), never silently.
func TestProcessRevertTransaction_StateMissingIsInconsistent(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 5, NextLogId: 10}
	txKey := domain.TransactionKey{LedgerName: "test-ledger", ID: 3}

	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&ledgerpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()
	mockStore.EXPECT().GetReverted(txKey).Return(false, nil)
	expectGetTransactionState(mockStore, txKey, nil, domain.ErrNotFound)

	order := &raftcmdpb.Order{
		Technical: revertOrderTechnical(),
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
						RevertTransaction: &raftcmdpb.RevertTransactionOrder{
							TransactionId: 3,
						},
					},
					},
				},
			},
		},
	}

	result, err := processor.ProcessOrder(order, mockStore)
	require.Error(t, err)
	require.Nil(t, result)

	var inconsistent *domain.ErrTransactionStateInconsistent
	require.ErrorAs(t, err, &inconsistent)
	require.Equal(t, uint64(3), inconsistent.TransactionID)
	require.Equal(t, "revert", inconsistent.Operation)
}

func TestProcessRevertTransaction_AlreadyReverted(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)

	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 5, NextLogId: 10}
	txKey := domain.TransactionKey{LedgerName: "test-ledger", ID: 3}

	expectGetBoundaries(mockStore, domain.LedgerKey{Name: "test-ledger"}, boundaries.AsReader(), nil)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&ledgerpb.LedgerInfo{Name: "test-ledger", Id: 1}).AsReader(), nil).AnyTimes()
	mockStore.EXPECT().GetReverted(txKey).Return(true, nil)

	order := &raftcmdpb.Order{
		Technical: revertOrderTechnical(),
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "test-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
						RevertTransaction: &raftcmdpb.RevertTransactionOrder{
							TransactionId: 3,
						},
					},
					},
				},
			},
		},
	}

	result, err := processor.ProcessOrder(order, mockStore)
	require.Error(t, err)
	require.Nil(t, result)

	var alreadyReverted *domain.ErrTransactionAlreadyReverted
	require.ErrorAs(t, err, &alreadyReverted)
	require.Equal(t, uint64(3), alreadyReverted.TransactionID)
}

func TestProcessRevertTransaction_EmptyPostingsIsInconsistent(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mockStore := NewMockScope(ctrl)
	boundaries := &raftcmdpb.LedgerBoundaries{NextTransactionId: 5}
	txKey := domain.TransactionKey{LedgerName: "test-ledger", ID: 3}
	mockStore.EXPECT().GetReverted(txKey).Return(false, nil)
	// Returning a real state proves this is the empty-postings guard, not the
	// earlier absent-state guard. No volume or transaction writes are allowed.
	expectGetTransactionState(mockStore, txKey, (&commonpb.TransactionState{
		Timestamp: &ledgerpb.Timestamp{Data: 1},
	}).AsReader(), nil)
	payload, err := processRevertTransaction("test-ledger", &raftcmdpb.RevertTransactionOrder{TransactionId: 3}, &Context{
		Scope: mockStore, Boundaries: boundaries, LedgerInfo: (&ledgerpb.LedgerInfo{}).AsReader(),
	})
	require.Nil(t, payload)
	var inconsistent *domain.ErrTransactionStateInconsistent
	require.ErrorAs(t, err, &inconsistent)
	require.Equal(t, uint64(3), inconsistent.TransactionID)
	require.Equal(t, "revert", inconsistent.Operation)
	require.Equal(t, uint64(5), boundaries.GetNextTransactionId())
}

// revertTestTargetPostings is the target state these fixtures serve. Admission
// binds a digest of what it observed on every revert order, and apply rejects an
// order that carries none, so the fixtures stamp the matching digest rather than
// rely on a tolerated empty field.
func revertTestTargetPostings() []*ledgerpb.Posting {
	return []*ledgerpb.Posting{{
		Source:      "bank",
		Destination: "users:123",
		Amount:      ledgerpb.NewUint256FromUint64(100),
		Asset:       "USD",
	}}
}

func revertOrderTechnical() *raftcmdpb.OrderTechnical {
	return &raftcmdpb.OrderTechnical{
		RevertTargetDigest: domain.RevertTargetDigest(revertTestTargetPostings(), true),
	}
}
