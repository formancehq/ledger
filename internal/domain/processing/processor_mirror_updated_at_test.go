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

// A marked mirror ingest stamps a transaction it changes with the source v2 log
// date; an unmarked one, or one that changes nothing, leaves the stamp absent.
func TestMirrorIngestTransactionUpdatedAt(t *testing.T) {
	t.Parallel()

	sourceDate := &commonpb.Timestamp{Data: 1200000000}
	txTarget := &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: 5}}

	for _, tc := range []struct {
		name     string
		entry    *raftcmdpb.MirrorLogEntry
		state    *commonpb.TransactionState
		marked   bool
		wantErr  bool
		wantPut  bool
		wantDate *commonpb.Timestamp
	}{
		{
			name:     "marked save",
			entry:    &raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{SavedMetadata: &raftcmdpb.MirrorSavedMetadata{Target: txTarget, Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}}}},
			state:    &commonpb.TransactionState{CreatedByLog: 1},
			marked:   true,
			wantPut:  true,
			wantDate: sourceDate,
		},
		{
			name:    "unmarked save",
			entry:   &raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{SavedMetadata: &raftcmdpb.MirrorSavedMetadata{Target: txTarget, Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}}}},
			state:   &commonpb.TransactionState{CreatedByLog: 1},
			wantPut: true,
		},
		{
			name:    "marked save of the current value",
			entry:   &raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{SavedMetadata: &raftcmdpb.MirrorSavedMetadata{Target: txTarget, Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}}}},
			state:   &commonpb.TransactionState{CreatedByLog: 1, Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}},
			marked:  true,
			wantPut: true,
		},
		{
			name:     "marked delete of an existing key",
			entry:    &raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_DeletedMetadata{DeletedMetadata: &raftcmdpb.MirrorDeletedMetadata{Target: txTarget, Key: "k"}}},
			state:    &commonpb.TransactionState{CreatedByLog: 1, Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}},
			marked:   true,
			wantPut:  true,
			wantDate: sourceDate,
		},
		{
			name:    "marked delete of an absent key",
			entry:   &raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_DeletedMetadata{DeletedMetadata: &raftcmdpb.MirrorDeletedMetadata{Target: txTarget, Key: "other"}}},
			state:   &commonpb.TransactionState{CreatedByLog: 1, Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}},
			marked:  true,
			wantPut: true,
		},
		{
			name:   "marked delete on a transaction without metadata",
			entry:  &raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_DeletedMetadata{DeletedMetadata: &raftcmdpb.MirrorDeletedMetadata{Target: txTarget, Key: "k"}}},
			state:  &commonpb.TransactionState{CreatedByLog: 1},
			marked: true,
		},
		{
			name:    "marked transaction metadata without a source date",
			entry:   &raftcmdpb.MirrorLogEntry{Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{SavedMetadata: &raftcmdpb.MirrorSavedMetadata{Target: txTarget, Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}}}},
			marked:  true,
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			mockStore := NewMockScope(ctrl)
			expectDefaultMetadataLimits(mockStore)
			processor, err := NewRequestProcessor(nil, 0)
			require.NoError(t, err)

			ledgerKey := domain.LedgerKey{Name: "mirror-ledger"}
			expectGetLedger(mockStore, ledgerKey, (&commonpb.LedgerInfo{Name: "mirror-ledger", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR}).AsReader(), nil).AnyTimes()
			expectGetBoundaries(mockStore, ledgerKey, (&raftcmdpb.LedgerBoundaries{NextTransactionId: 10, NextLogId: 1, LastMirrorV2LogId: 1}).AsReader(), nil)
			mockStore.EXPECT().GetDate().Return((&commonpb.Timestamp{Data: 1300000000}).AsReader()).AnyTimes()
			mockStore.EXPECT().GetNextSequenceID().Return(uint64(1)).AnyTimes()
			mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(1), nil).AnyTimes()

			txKey := domain.TransactionKey{LedgerName: "mirror-ledger", ID: 5}
			if tc.state != nil {
				expectGetTransactionState(mockStore, txKey, tc.state.AsReader(), nil)
			}
			var put *commonpb.TransactionState
			if tc.wantPut {
				expectPutTransactionState(t, mockStore, txKey, nil, func(_ domain.TransactionKey, st *commonpb.TransactionState) { put = st })
			}
			if !tc.wantErr {
				expectPutBoundaries(t, mockStore, ledgerKey, nil)
			}

			entry := tc.entry
			entry.V2LogId = 2
			if !tc.wantErr {
				entry.Date = sourceDate
			}
			order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger:  "mirror-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: entry}},
			}}}

			var marker []uint32
			if tc.marked {
				marker = []uint32{uint32(capabilities.TransactionUpdatedAt)}
			}
			_, processErr := processor.ProcessOrders([]*raftcmdpb.Order{order}, mockFactory(mockStore), noopSink{}, marker)
			if tc.wantErr {
				var invalid *domain.ErrInvalidExecutionPlan
				require.ErrorAs(t, processErr, &invalid)

				return
			}
			require.Nil(t, processErr)
			if tc.wantPut {
				require.NotNil(t, put)
				require.Equal(t, tc.wantDate.GetData(), put.GetUpdatedAt().GetData())
				require.Equal(t, tc.wantDate == nil, put.GetUpdatedAt() == nil)
			}
		})
	}
}

// A marked mirror revert stamps the original transaction with the source v2
// log date; an unmarked one leaves its stamp absent.
func TestMirrorRevertTransactionUpdatedAt(t *testing.T) {
	t.Parallel()

	sourceDate := &commonpb.Timestamp{Data: 1200000000}
	for _, marked := range []bool{true, false} {
		t.Run(map[bool]string{true: "marked", false: "unmarked"}[marked], func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			mockStore := NewMockScope(ctrl)
			expectDefaultMetadataLimits(mockStore)
			processor, err := NewRequestProcessor(nil, 0)
			require.NoError(t, err)

			ledgerKey := domain.LedgerKey{Name: "mirror-ledger"}
			expectGetLedger(mockStore, ledgerKey, (&commonpb.LedgerInfo{Name: "mirror-ledger", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR}).AsReader(), nil).AnyTimes()
			expectGetBoundaries(mockStore, ledgerKey, (&raftcmdpb.LedgerBoundaries{NextTransactionId: 10, NextLogId: 1, LastMirrorV2LogId: 1}).AsReader(), nil)
			mockStore.EXPECT().GetDate().Return((&commonpb.Timestamp{Data: 1300000000}).AsReader()).AnyTimes()
			mockStore.EXPECT().GetNextSequenceID().Return(uint64(1)).AnyTimes()
			mockStore.EXPECT().IncrementNextSequenceID().Return(uint64(1), nil).AnyTimes()

			origKey := domain.TransactionKey{LedgerName: "mirror-ledger", ID: 5}
			mockStore.EXPECT().PutReverted(origKey, true)
			expectGetTransactionState(mockStore, origKey, (&commonpb.TransactionState{CreatedByLog: 1}).AsReader(), nil)
			var orig *commonpb.TransactionState
			expectPutTransactionState(t, mockStore, origKey, nil, func(_ domain.TransactionKey, st *commonpb.TransactionState) { orig = st })
			expectPutTransactionState(t, mockStore, domain.TransactionKey{LedgerName: "mirror-ledger", ID: 42}, nil, func(domain.TransactionKey, *commonpb.TransactionState) {})
			expectPutBoundaries(t, mockStore, ledgerKey, nil)

			order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: "mirror-ledger",
				Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{MirrorIngest: &raftcmdpb.MirrorIngestOrder{Entry: &raftcmdpb.MirrorLogEntry{
					V2LogId: 2,
					Date:    sourceDate,
					Data: &raftcmdpb.MirrorLogEntry_RevertedTransaction{RevertedTransaction: &raftcmdpb.MirrorRevertedTransaction{
						RevertedTransactionId: 5,
						NewTransactionId:      42,
					}},
				}}},
			}}}
			var marker []uint32
			if marked {
				marker = []uint32{uint32(capabilities.TransactionUpdatedAt)}
			}
			_, processErr := processor.ProcessOrders([]*raftcmdpb.Order{order}, mockFactory(mockStore), noopSink{}, marker)
			require.Nil(t, processErr)
			require.NotNil(t, orig)
			if marked {
				require.True(t, sourceDate.EqualVT(orig.GetUpdatedAt()))
			} else {
				require.Nil(t, orig.GetUpdatedAt())
			}
		})
	}
}
