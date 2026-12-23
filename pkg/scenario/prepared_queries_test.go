package scenario

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestSetupPreparedQueriesPassAdmission(t *testing.T) {
	t.Parallel()

	for name, setup := range map[string]func() []*servicepb.Request{
		"marketplace":          MarketplaceSetupActions,
		"gaming-wallet":        GamingWalletSetupActions,
		"lending-lifecycle":    LendingLifecycleSetupActions,
		"subscription":         SubscriptionSetupActions,
		"multi-currency":       MultiCurrencySetupActions,
		"multi-ledger-payroll": MultiLedgerPayrollSetupActions,
		"operations-lifecycle": OperationsLifecycleSetupActions,
		"stress-invariants":    StressInvariantsSetupActions,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for _, action := range setup() {
				request := action.GetCreatePreparedQuery()
				if request == nil {
					continue
				}
				query := request.GetQuery()
				require.NotNil(t, query)
				require.NoError(t, domain.ValidateFilterAdmissionShape(query.GetFilter(), query.GetTarget()),
					"prepared query %s must be accepted before the scenario can run", query.GetName())
			}
		})
	}
}
