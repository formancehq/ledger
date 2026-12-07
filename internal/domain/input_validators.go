package domain

import (
	googleproto "google.golang.org/protobuf/proto"

	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// The handlers are copied by NewInputValidators and cannot be changed after
// initialization. They are used only by the admission path.
var admissionInputValidators = ledgerproto.NewInputValidators(map[string]ledgerproto.InputValidator{
	raftcmdpb.OrderInputValidator: func(message googleproto.Message) ledgerproto.ValidationError {
		order, ok := message.(*raftcmdpb.Order)
		if !ok {
			return &ledgerproto.InputValidatorUnavailable{Name: raftcmdpb.OrderInputValidator + ": expected Order"}
		}

		return ValidateOrderMetadataShape(order)
	},
	raftcmdpb.LedgerApplyOrderInputValidator: func(message googleproto.Message) ledgerproto.ValidationError {
		apply, ok := message.(*raftcmdpb.LedgerApplyOrder)
		if !ok {
			return &ledgerproto.InputValidatorUnavailable{Name: raftcmdpb.LedgerApplyOrderInputValidator + ": expected LedgerApplyOrder"}
		}

		return ValidateLedgerApplyInputShape(apply)
	},
	raftcmdpb.UpdatePreparedQueryOrderInputValidator: func(message googleproto.Message) ledgerproto.ValidationError {
		update, ok := message.(*raftcmdpb.UpdatePreparedQueryOrder)
		if !ok {
			return &ledgerproto.InputValidatorUnavailable{Name: raftcmdpb.UpdatePreparedQueryOrderInputValidator + ": expected UpdatePreparedQueryOrder"}
		}
		if update.Target == nil {
			return nil
		}

		return ValidateFilterForTarget(update.GetFilter(), update.GetTarget())
	},
	commonpb.PreparedQueryInputValidator: func(message googleproto.Message) ledgerproto.ValidationError {
		query, ok := message.(*commonpb.PreparedQuery)
		if !ok {
			return &ledgerproto.InputValidatorUnavailable{Name: commonpb.PreparedQueryInputValidator + ": expected PreparedQuery"}
		}

		return ValidateFilterForTarget(query.GetFilter(), query.GetTarget())
	},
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
