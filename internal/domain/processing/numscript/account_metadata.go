package numscript

import (
	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// ProjectAccountMetadata validates the VM's ordered account writes and
// builds the Ledger metadata applied by the FSM.
func ProjectAccountMetadata(rows numscriptlib.SetAccountsMetadata) (map[string]*commonpb.MetadataMap, domain.Describable) {
	if len(rows) == 0 {
		return nil, nil
	}

	metadata := make(map[string]*commonpb.MetadataMap, len(rows))
	for _, row := range rows {
		if row.Scope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}
		if err := domain.ValidateMetadataKey(row.Key); err != nil {
			return nil, &domain.ErrAccountValidation{Account: row.Account, Cause: err}
		}
		if err := domain.ValidateMetadataString(row.Key, row.Value); err != nil {
			return nil, &domain.ErrAccountValidation{Account: row.Account, Cause: err}
		}

		account := metadata[row.Account]
		if account == nil {
			account = &commonpb.MetadataMap{Values: make(map[string]*commonpb.MetadataValue)}
			metadata[row.Account] = account
		}

		account.Values[row.Key] = commonpb.NewStringValue(row.Value)
	}

	return metadata, nil
}
