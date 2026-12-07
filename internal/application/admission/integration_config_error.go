package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
)

// invalidIntegrationConfig is an admission-only error. It owns safe public details
// rather than minting a typed audited failure code: this rejection never enters
// Raft, the audit chain or the idempotency projection.
type invalidIntegrationConfig struct {
	code    string
	message string
}

func (e *invalidIntegrationConfig) Error() string             { return e.message }
func (e *invalidIntegrationConfig) ValidationCode() string    { return e.code }
func (*invalidIntegrationConfig) Kind() ledgerproto.ErrorKind { return domain.KindValidation }
func (*invalidIntegrationConfig) Reason() string              { return domain.ErrReasonValidation }
func (e *invalidIntegrationConfig) PublicDetails() (string, map[string]string, bool) {
	return e.message, nil, true
}
