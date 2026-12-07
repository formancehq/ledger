package admission

import (
	"unicode/utf8"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// validateOrder validates request safety on a fully-constructed order before it
// enters the Raft pipeline. This is the single validation gate for all write
// paths (gRPC, HTTP, bulk). Generated cron viability checks run only here;
// cron syntax failures remain audited FSM outcomes.
func validateOrder(order *raftcmdpb.Order) error {
	// VT unmarshalling does not guarantee valid UTF-8 for protobuf strings.
	// Reject malformed input before it can become an audited failure fact:
	// replay and the checker validate the persisted protobuf strings.
	if !validOrderUTF8(order.ProtoReflect()) {
		return &domain.BusinessError{Err: invalidUTF8Order{}}
	}

	if err := validateMirrorAccountTypePersistence(order); err != nil {
		return &domain.BusinessError{Err: err}
	}
	if err := validateOrderSigningKey(order); err != nil {
		return &domain.BusinessError{Err: err}
	}
	// Runs before the cron parser, which panics on a time zone prefix without a
	// following space.
	if err := validateOrderQueryCheckpointSchedule(order); err != nil {
		return &domain.BusinessError{Err: err}
	}
	if err := order.ValidateInputWith(admissionInputValidators); err != nil {
		return &domain.BusinessError{Err: err}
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


// validateMirrorAccountTypePersistence rejects transient account types on mirrors.
func validateMirrorAccountTypePersistence(order *raftcmdpb.Order) domain.Describable {
	create := order.GetLedgerScoped().GetCreateLedger()
	if create.GetMode() == commonpb.LedgerMode_LEDGER_MODE_MIRROR {
		for _, accountType := range create.GetAccountTypes() {
			if accountType.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
				return ErrMirrorTransientAccountType
			}
		}
	}

	return nil
}

// validateOrderSigningKey rejects algorithms without a compiled verifier and
// keys whose encoding does not match that algorithm. Only Ed25519 is currently
// supported; its 32-byte key is stored in the versioned signing-key row.
func validateOrderSigningKey(order *raftcmdpb.Order) domain.Describable {
	reg, ok := order.GetSystemScoped().GetPayload().(*raftcmdpb.SystemScopedOrder_RegisterSigningKey)
	if !ok {
		return nil
	}
	if !signing.Supported(reg.RegisterSigningKey.GetAlgorithm()) {
		return ErrSigningAlgorithmUnsupported
	}

	if err := reg.RegisterSigningKey.ValidateInput(); err != nil {
		return err
	}

	return nil
}
