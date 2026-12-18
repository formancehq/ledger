package raftcmdpb

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestCanCheckSkipBeforePreparation(t *testing.T) {
	t.Parallel()

	const (
		referenceConflict = commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT
		alreadyReverted   = commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED
		metadataMissing   = commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND
		accountTypeExists = commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS
	)
	for _, tc := range []struct {
		name   string
		data   isLedgerApplyOrder_Data
		reason commonpb.ErrorReason
		want   bool
	}{
		{"create with reference", &LedgerApplyOrder_CreateTransaction{CreateTransaction: &CreateTransactionOrder{Reference: "ref"}}, referenceConflict, true},
		{"create without reference", &LedgerApplyOrder_CreateTransaction{CreateTransaction: &CreateTransactionOrder{}}, referenceConflict, true},
		{"script with reference", &LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: &ExecuteNumscriptOrder{Reference: "ref"}}, referenceConflict, true},
		{"script without reference", &LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: &ExecuteNumscriptOrder{}}, referenceConflict, true},
		{"revert", &LedgerApplyOrder_RevertTransaction{RevertTransaction: &RevertTransactionOrder{}}, alreadyReverted, true},
		{"revert with wrong reason", &LedgerApplyOrder_RevertTransaction{RevertTransaction: &RevertTransactionOrder{}}, referenceConflict, false},
		{"account metadata", &LedgerApplyOrder_DeleteMetadata{DeleteMetadata: &DeleteMetadataOrder{Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "world"}}}}}, metadataMissing, true},
		{"transaction metadata", &LedgerApplyOrder_DeleteMetadata{DeleteMetadata: &DeleteMetadataOrder{Target: &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: 1}}}}, metadataMissing, true},
		{"account type", &LedgerApplyOrder_AddAccountType{AddAccountType: &AddAccountTypeOrder{}}, accountTypeExists, true},
		{"remove account type", &LedgerApplyOrder_RemoveAccountType{RemoveAccountType: &RemoveAccountTypeOrder{}}, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_NOT_FOUND, true},
		{"unrelated action", &LedgerApplyOrder_AddMetadata{AddMetadata: &SaveMetadataOrder{}}, metadataMissing, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			order := &LedgerApplyOrder{Data: tc.data}
			require.False(t, CanCheckSkipBeforePreparation(order))
			order.SkippableReasons = []commonpb.ErrorReason{tc.reason}
			require.Equal(t, tc.want, CanCheckSkipBeforePreparation(order))
		})
	}
}
