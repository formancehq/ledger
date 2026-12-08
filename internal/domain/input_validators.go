package domain

import (
	googleproto "google.golang.org/protobuf/proto"

	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// Domain-owned custom input rules are registered during package initialization.
// Generated validation uses them only on new input, never during FSM replay.
func init() {
	for name, handler := range map[string]ledgerproto.InputValidator{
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
	} {
		ledgerproto.RegisterInputValidator(name, handler)
	}
}
