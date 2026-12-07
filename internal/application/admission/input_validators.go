package admission

import (
	"unicode/utf8"

	googleproto "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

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

// invalidUTF8Order is an admission-only validation error. It never enters the
// FSM audit schema, and it does not echo malformed bytes to an API client.
type invalidUTF8Order struct{}

func (invalidUTF8Order) Error() string          { return "request contains invalid UTF-8" }
func (invalidUTF8Order) Kind() domain.ErrorKind { return domain.KindValidation }
func (invalidUTF8Order) Reason() string         { return domain.ErrReasonValidation }
func (invalidUTF8Order) PublicDetails() (string, map[string]string, bool) {
	return "request contains invalid UTF-8", nil, true
}

// Walk the protobuf graph iteratively. Some valid orders carry deeply nested
// values; a recursive string scan would impose an unrelated depth limit or
// exhaust the admission goroutine's stack before domain validation runs.
func validOrderUTF8(root protoreflect.Message) bool {
	stack := []protoreflect.Message{root}
	for len(stack) > 0 {
		message := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		valid := true
		message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
			check := func(value protoreflect.Value) bool {
				switch field.Kind() {
				case protoreflect.StringKind:
					return utf8.ValidString(value.String())
				case protoreflect.MessageKind:
					stack = append(stack, value.Message())
				}

				return true
			}
			switch {
			case field.IsMap():
				value.Map().Range(func(key protoreflect.MapKey, item protoreflect.Value) bool {
					if field.MapKey().Kind() == protoreflect.StringKind && !utf8.ValidString(key.String()) {
						valid = false

						return false
					}
					switch field.MapValue().Kind() {
					case protoreflect.StringKind:
						valid = utf8.ValidString(item.String())
					case protoreflect.MessageKind:
						stack = append(stack, item.Message())
					}

					return valid
				})
			case field.IsList():
				list := value.List()
				for i := 0; i < list.Len() && valid; i++ {
					valid = check(list.Get(i))
				}
			default:
				valid = check(value)
			}

			return valid
		})
		if !valid {
			return false
		}
	}

	return true
}
