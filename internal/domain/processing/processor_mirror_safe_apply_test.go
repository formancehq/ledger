package processing

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestIsMirrorSafeApplyAccountTypePersistence(t *testing.T) {
	t.Parallel()
	for persistence, want := range map[commonpb.AccountTypePersistence]bool{
		commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT: false,
		commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL: true,
		commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL:    true,
	} {
		apply := &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{
			AccountType: &commonpb.AccountType{Persistence: persistence},
		}}}
		require.Equal(t, want, isMirrorSafeApply(apply), "%s", persistence)
	}
}
