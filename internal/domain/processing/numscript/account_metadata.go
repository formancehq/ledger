package numscript

import (
	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// ProjectAccountMetadata maps the VM's ordered account writes to Ledger
// metadata. Apply checks each key and value in VM order before merging caller
// values. Admission projects the same writes without deciding that verdict.
func ProjectAccountMetadata(rows numscriptlib.SetAccountsMetadata, validateValues bool) (map[string]*commonpb.MetadataMap, domain.Describable) {
	if len(rows) == 0 {
		return nil, nil
	}

	metadata := make(map[string]*commonpb.MetadataMap, len(rows))
	for _, row := range rows {
		if row.Scope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}
		if validateValues {
			if err := domain.ValidateMetadataKey(row.Key); err != nil {
				return nil, &domain.ErrAccountValidation{Account: row.Account, Cause: err}
			}
			if err := domain.ValidateMetadataString(row.Key, row.Value); err != nil {
				return nil, &domain.ErrAccountValidation{Account: row.Account, Cause: err}
			}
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
