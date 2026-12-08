package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
	googleproto "google.golang.org/protobuf/proto"
)

func TestInputValidatorRegistry(t *testing.T) {
	t.Parallel()
	registry := &inputValidatorRegistry{}
	handler := func(googleproto.Message) ValidationError { return nil }
	registry.register("shape", handler)
	require.NoError(t, registry.validate("shape", nil))
	var missing *InputValidatorUnavailable
	require.ErrorAs(t, registry.validate("missing", nil), &missing)
	require.Equal(t, KindInternal, missing.Kind())
	require.PanicsWithValue(t, "input validator registration after validation", func() {
		registry.register("late", handler)
	})
}

func TestInputValidatorRegistryRejectsInvalidRegistration(t *testing.T) {
	t.Parallel()
	registry := &inputValidatorRegistry{}
	handler := func(googleproto.Message) ValidationError { return nil }
	require.PanicsWithValue(t, "input validator name and handler are required", func() {
		registry.register("", handler)
	})
	require.PanicsWithValue(t, "input validator name and handler are required", func() {
		registry.register("shape", nil)
	})
	registry.register("shape", handler)
	require.PanicsWithValue(t, `input validator "shape" is already registered`, func() {
		registry.register("shape", handler)
	})
}

func TestInputValidatorRegistryChecksRequiredHooksBeforeRequests(t *testing.T) {
	t.Parallel()
	registry := &inputValidatorRegistry{}
	handler := func(googleproto.Message) ValidationError { return nil }
	registry.register("first", handler)
	var missing *InputValidatorUnavailable
	require.ErrorAs(t, registry.checkRequired([]string{"first", "second"}), &missing)
	require.Equal(t, "second", missing.Name)
	require.PanicsWithValue(t, "input validator registration after validation", func() {
		registry.register("second", handler)
	})

	complete := &inputValidatorRegistry{}
	complete.register("first", handler)
	complete.register("second", handler)
	require.NoError(t, complete.checkRequired([]string{"first", "second"}))
	require.NoError(t, complete.validate("second", nil))
}
