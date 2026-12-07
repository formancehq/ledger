package proto_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	googleproto "google.golang.org/protobuf/proto"

	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestInputValidators(t *testing.T) {
	t.Parallel()
	filter := &commonpb.QueryFilter{}
	handlers := map[string]ledgerproto.InputValidator{
		"shape": func(message googleproto.Message) ledgerproto.ValidationError {
			require.Same(t, filter, message)

			return &ledgerproto.FieldError{PublicMessage: "invalid filter", Code: "INVALID_FILTER"}
		},
	}
	validators := ledgerproto.NewInputValidators(handlers)
	delete(handlers, "shape")

	require.ErrorContains(t, validators.Validate("shape", filter), "invalid filter")
	var missing *ledgerproto.InputValidatorUnavailable
	require.ErrorAs(t, validators.Validate("missing", filter), &missing)
	require.Equal(t, ledgerproto.KindInternal, missing.Kind())
	extended := validators.With("extra", func(googleproto.Message) ledgerproto.ValidationError { return nil })
	require.ErrorAs(t, validators.Validate("extra", filter), &missing)
	require.NoError(t, extended.Validate("extra", filter))
	require.ErrorContains(t, extended.Validate("shape", filter), "invalid filter")
}
