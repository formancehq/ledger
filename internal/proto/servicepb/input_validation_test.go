package servicepb

import (
	"errors"
	"testing"

	"github.com/formancehq/ledger/v3/internal/proto"
)

func TestGetAccountRequestValidateInput(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		request *GetAccountRequest
		path    string
	}{
		{name: "missing ledger", request: &GetAccountRequest{Address: "users:alice"}, path: "ledger"},
		{name: "missing address", request: &GetAccountRequest{Ledger: "ledger"}, path: "address"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var fieldError *proto.FieldError
			if err := tc.request.ValidateInput(); !errors.As(err, &fieldError) || fieldError.Path != tc.path {
				t.Fatalf("expected %s validation error, got %v", tc.path, err)
			}
		})
	}

	if err := (&GetAccountRequest{Ledger: "ledger", Address: "users:alice"}).ValidateInput(); err != nil {
		t.Fatalf("valid account request rejected: %v", err)
	}
}

func TestGetTransactionRequestValidateInput(t *testing.T) {
	t.Parallel()

	request := &GetTransactionRequest{Ledger: "ledger"}
	if err := request.ValidateInput(); err != nil {
		t.Fatalf("mirror transaction ID zero must be accepted: %v", err)
	}

	request.TransactionId = 1
	if err := request.ValidateInput(); err != nil {
		t.Fatalf("valid transaction request rejected: %v", err)
	}

	request.Ledger = ""
	var fieldError *proto.FieldError
	if err := request.ValidateInput(); !errors.As(err, &fieldError) || fieldError.Path != "ledger" {
		t.Fatalf("expected missing ledger error, got %v", err)
	}
}

func TestNumscriptReadRequestsValidateInput(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		validate func() proto.ValidationError
		path     string
	}{
		{name: "get missing name", validate: func() proto.ValidationError {
			return (&GetNumscriptRequest{Ledger: "ledger"}).ValidateInput()
		}, path: "name"},
		{name: "get missing ledger", validate: func() proto.ValidationError {
			return (&GetNumscriptRequest{Name: "script"}).ValidateInput()
		}, path: "ledger"},
		{name: "list missing ledger", validate: func() proto.ValidationError {
			return (&ListNumscriptsRequest{}).ValidateInput()
		}, path: "ledger"},
		{name: "versions missing name", validate: func() proto.ValidationError {
			return (&ListNumscriptVersionsRequest{Ledger: "ledger"}).ValidateInput()
		}, path: "name"},
		{name: "versions missing ledger", validate: func() proto.ValidationError {
			return (&ListNumscriptVersionsRequest{Name: "script"}).ValidateInput()
		}, path: "ledger"},
		{name: "usage missing name", validate: func() proto.ValidationError {
			return (&GetTemplateUsageRequest{Ledger: "ledger"}).ValidateInput()
		}, path: "name"},
		{name: "usage missing ledger", validate: func() proto.ValidationError {
			return (&GetTemplateUsageRequest{Name: "script"}).ValidateInput()
		}, path: "ledger"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var fieldError *proto.FieldError
			if err := tc.validate(); !errors.As(err, &fieldError) || fieldError.Path != tc.path {
				t.Fatalf("expected %s validation error, got %v", tc.path, err)
			}
		})
	}

	for _, validate := range []func() proto.ValidationError{
		func() proto.ValidationError {
			return (&GetNumscriptRequest{Ledger: "ledger", Name: "script"}).ValidateInput()
		},
		func() proto.ValidationError {
			return (&ListNumscriptsRequest{Ledger: "ledger"}).ValidateInput()
		},
		func() proto.ValidationError {
			return (&ListNumscriptVersionsRequest{Ledger: "ledger", Name: "script"}).ValidateInput()
		},
		func() proto.ValidationError {
			return (&GetTemplateUsageRequest{Ledger: "ledger", Name: "script"}).ValidateInput()
		},
	} {
		if err := validate(); err != nil {
			t.Fatalf("valid numscript read rejected: %v", err)
		}
	}
}
