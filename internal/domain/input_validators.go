package domain

import (
	googleproto "google.golang.org/protobuf/proto"

	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// The handlers are copied by NewInputValidators and cannot be changed after
// initialization. They are used only by the admission path.
var admissionInputValidators = ledgerproto.NewInputValidators(map[string]ledgerproto.InputValidator{
	commonpb.QueryFilterInputValidator: func(message googleproto.Message) ledgerproto.ValidationError {
		filter, ok := message.(*commonpb.QueryFilter)
		if !ok {
			return &ledgerproto.InputValidatorUnavailable{Name: commonpb.QueryFilterInputValidator + ": expected QueryFilter"}
		}

		return ValidateFilterAdmissionShape(filter)
	},
})

// AdmissionInputValidators returns domain-owned structural checks for generated
// protobuf validation. The FSM's replay-time validation remains unchanged.
func AdmissionInputValidators() ledgerproto.InputValidators { return admissionInputValidators }
