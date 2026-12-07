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

// With returns a new registry containing one additional handler. The receiver
// remains unchanged, so subsystem-specific validators can extend shared ones.
func (v InputValidators) With(name string, handler InputValidator) InputValidators {
	handlers := make(map[string]InputValidator, len(v.handlers)+1)
	maps.Copy(handlers, v.handlers)
	handlers[name] = handler

	return InputValidators{handlers: handlers}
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
