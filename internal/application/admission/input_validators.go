package admission

import (
	googleproto "google.golang.org/protobuf/proto"

	v2 "github.com/formancehq/ledger/v3/internal/adapter/v2"
	"github.com/formancehq/ledger/v3/internal/adapter/v2/celrewrite"
	"github.com/formancehq/ledger/v3/internal/domain"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// The admission registry extends domain-owned rules with checks that depend
// on adapter packages. NewInputValidators and With both copy their handlers.
var admissionInputValidators = domain.AdmissionInputValidators().With(
	raftcmdpb.CreateLedgerOrderInputValidator,
	func(message googleproto.Message) ledgerproto.ValidationError {
		create, ok := message.(*raftcmdpb.CreateLedgerOrder)
		if !ok {
			return &ledgerproto.InputValidatorUnavailable{Name: raftcmdpb.CreateLedgerOrderInputValidator + ": expected CreateLedgerOrder"}
		}

		return validateCreateLedgerMirrorInput(create)
	},
)

func validateCreateLedgerMirrorInput(create *raftcmdpb.CreateLedgerOrder) ledgerproto.ValidationError {
	source := create.GetMirrorSource()
	isMirror := create.GetMode() == commonpb.LedgerMode_LEDGER_MODE_MIRROR
	if source == nil {
		if isMirror {
			return ErrMirrorModeRequiresSource
		}

		return nil
	}
	if !isMirror {
		return ErrMirrorSourceRequiresMirrorMode
	}

	// These are the same compilers the mirror worker uses. Reject unusable
	// configurations before they can become audited orders.
	if _, err := celrewrite.NewRewriter(source.GetRewriteRules()); err != nil {
		return ErrMirrorRewriteRuleInvalid
	}
	if _, err := v2.NewAssetMapper(source.GetAssetMappings()); err != nil {
		return &mirrorAssetMappingError{cause: err}
	}

	return nil
}
