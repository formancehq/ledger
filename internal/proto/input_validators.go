package proto

import (
	"fmt"
	"sync"

	googleproto "google.golang.org/protobuf/proto"
)

// InputValidator checks an admission-only property of a protobuf message.
type InputValidator func(googleproto.Message) ValidationError

// inputValidatorRegistry is populated by the packages that own custom input
// rules during initialization. Checking the required hooks or invoking one
// seals registration, so a request cannot observe a partially updated set.
type inputValidatorRegistry struct {
	mu       sync.Mutex
	handlers map[string]InputValidator
	sealed   bool
}

var registeredInputValidators inputValidatorRegistry

// RegisterInputValidator installs a custom admission rule. Call it from the
// owning package's init function. Duplicate, nil, and late registrations are
// programming errors and panic rather than changing validation at runtime.
func RegisterInputValidator(name string, handler InputValidator) {
	registeredInputValidators.register(name, handler)
}

func (r *inputValidatorRegistry) register(name string, handler InputValidator) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sealed {
		panic("input validator registration after validation")
	}
	if name == "" || handler == nil {
		panic("input validator name and handler are required")
	}
	if r.handlers[name] != nil {
		panic(fmt.Sprintf("input validator %q is already registered", name))
	}
	if r.handlers == nil {
		r.handlers = make(map[string]InputValidator)
	}
	r.handlers[name] = handler
}

// CheckRequiredInputValidators verifies every custom hook declared by the
// generated schema and seals the registry. Admission calls this during package
// initialization, before it can accept a request.
func CheckRequiredInputValidators() error {
	return registeredInputValidators.checkRequired(requiredInputValidatorNames[:])
}

func (r *inputValidatorRegistry) checkRequired(names []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sealed = true
	for _, name := range names {
		if r.handlers[name] == nil {
			return &InputValidatorUnavailable{Name: name}
		}
	}

	return nil
}

// ValidateRegisteredInput invokes a registered hook. Missing hooks are server
// configuration errors, never successful validation of client input.
func ValidateRegisteredInput(name string, message googleproto.Message) ValidationError {
	return registeredInputValidators.validate(name, message)
}

func (r *inputValidatorRegistry) validate(name string, message googleproto.Message) ValidationError {
	r.mu.Lock()
	r.sealed = true
	handler := r.handlers[name]
	r.mu.Unlock()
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
