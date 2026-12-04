package proto

import (
	"fmt"
	"maps"

	googleproto "google.golang.org/protobuf/proto"
)

// InputValidator checks an admission-only property of a protobuf message.
type InputValidator func(googleproto.Message) ValidationError

// InputValidators is an immutable registry passed through generated validators.
// Construction copies the supplied map so callers cannot change its handlers
// while a request is being validated.
type InputValidators struct {
	handlers map[string]InputValidator
}

func NewInputValidators(handlers map[string]InputValidator) InputValidators {
	handlerCopy := make(map[string]InputValidator, len(handlers))
	maps.Copy(handlerCopy, handlers)

	return InputValidators{handlers: handlerCopy}
}

// Validate invokes a registered hook. Missing hooks are server configuration
// errors, never successful validation of client input.
func (v InputValidators) Validate(name string, message googleproto.Message) ValidationError {
	handler := v.handlers[name]
	if handler == nil {
		return &InputValidatorUnavailable{Name: name}
	}

	return handler(message)
}

type InputValidatorUnavailable struct{ Name string }

func (e *InputValidatorUnavailable) Error() string {
	return fmt.Sprintf("input validator %q is not registered", e.Name)
}
func (*InputValidatorUnavailable) Kind() ErrorKind { return KindInternal }
func (*InputValidatorUnavailable) Reason() string  { return "INTERNAL" }
