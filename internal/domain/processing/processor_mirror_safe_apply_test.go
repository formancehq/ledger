package processing

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestMirrorSafeAccountType(t *testing.T) {
	t.Parallel()
	require.True(t, isMirrorSafeApply(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: &commonpb.AccountType{Name: "users", Pattern: "users:{id}"}}}}))
}
