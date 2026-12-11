package incarnationprojection

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestMetadataOnlyNumscriptLogTouchesAccountsWithWrites(t *testing.T) {
	t.Parallel()
	log := &commonpb.Log{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
		Apply: &commonpb.ApplyLedgerLog{
			LedgerName: "ledger",
			Log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{
				AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{AccountMetadata: map[string]*commonpb.MetadataMap{
					"users:alice": {Values: map[string]*commonpb.MetadataValue{"role": commonpb.NewStringValue("viewer")}},
					"users:bob":   {},
				}},
			}}},
		},
	}}}
	touched := make(map[domain.AccountKey]struct{})
	firstUsages := make(map[domain.AccountKey]*commonpb.Timestamp)
	require.NoError(t, (&folder{}).processLog(log, &commonpb.Timestamp{Data: 7}, proposalAccountWrites{touched: touched, firstUsages: firstUsages}))
	require.Equal(t, map[domain.AccountKey]struct{}{
		{LedgerName: "ledger", Account: "users:alice"}: {},
	}, touched)
	require.Equal(t, map[domain.AccountKey]*commonpb.Timestamp{
		{LedgerName: "ledger", Account: "users:alice"}: {Data: 7},
	}, firstUsages)
}

// A malformed untouched scratch cell makes any account-wide scan fail. Its
// cardinality cannot affect metadata-only verification or a single-cell write.
