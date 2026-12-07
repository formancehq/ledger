package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
)

var ErrPostingAmountRequired = postingAmountRequired{}

type postingAmountRequired struct{}

func (postingAmountRequired) Error() string               { return "posting amount is required" }
func (postingAmountRequired) ValidationCode() string      { return "POSTING_AMOUNT_REQUIRED" }
func (postingAmountRequired) Kind() ledgerproto.ErrorKind { return domain.KindValidation }
func (postingAmountRequired) Reason() string              { return domain.ErrReasonValidation }
func (postingAmountRequired) PublicDetails() (string, map[string]string, bool) {
	return "posting amount is required", nil, true
}
