package proto_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	googleproto "google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestGeneratedInputErrorIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, source, destination, path string
	}{
		{name: "source", path: "source"},
		{name: "destination", source: "users:source", path: "destination"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := (&commonpb.Posting{Source: tc.source, Destination: tc.destination}).ValidateInput()
			var typed *proto.AccountAddressEmpty
			require.ErrorAs(t, err, &typed)
			var field *proto.FieldError
			require.ErrorAs(t, err, &field)
			require.Equal(t, tc.path, field.Path)
			require.Equal(t, "ACCOUNT_ADDRESS_EMPTY", field.ValidationCode())
			require.ErrorIs(t, err, domain.ErrAccountAddressEmpty)
			require.False(t, errors.Is(err, domain.ErrAssetInvalid))
			message, metadata, public := domain.PublicErrorDetails(err)
			require.True(t, public)
			require.Equal(t, "account address empty", message)
			require.Empty(t, metadata)
		})
	}
}

func TestGeneratedMapKeyValidationSelectsSmallestInvalidAddress(t *testing.T) {
	t.Parallel()
	order := &raftcmdpb.CreateTransactionOrder{AccountMetadata: map[string]*commonpb.MetadataMap{
		"bad!": {},
		"":     {},
	}}
	err := order.ValidateInput()
	require.ErrorIs(t, err, domain.ErrAccountAddressEmpty)
	var field *proto.FieldError
	require.ErrorAs(t, err, &field)
	require.Equal(t, "account_metadata", field.Path)
	require.Equal(t, "map_key_non_zero", field.Rule)
}

func TestGeneratedTargetAccountValidation(t *testing.T) {
	t.Parallel()
	target := &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "a::b"}}}
	err := target.ValidateInput()
	require.ErrorIs(t, err, domain.ErrAccountAddressEmptySegment)
	var field *proto.FieldError
	require.ErrorAs(t, err, &field)
	require.Equal(t, "addr", field.Path)
}

func TestGeneratedInitialAccountTypeMapValidation(t *testing.T) {
	t.Parallel()
	validators := proto.NewInputValidators(map[string]proto.InputValidator{
		raftcmdpb.CreateLedgerOrderInputValidator: func(googleproto.Message) proto.ValidationError { return nil },
	})
	create := &raftcmdpb.CreateLedgerOrder{AccountTypes: map[string]*commonpb.AccountType{
		"wallet":  {Pattern: "users:{id}"},
		"missing": nil,
	}}
	require.NoError(t, create.ValidateInputWith(validators))
	create.AccountTypes["wallet"] = &commonpb.AccountType{Pattern: string(make([]byte, 4097))}
	require.ErrorIs(t, create.ValidateInputWith(validators), domain.ErrAccountTypePatternTooLong)
	create.AccountTypes = map[string]*commonpb.AccountType{"a": {}, string(make([]byte, 257)): {}}
	require.ErrorIs(t, create.ValidateInputWith(validators), domain.ErrAccountTypeNameTooLong)
}
