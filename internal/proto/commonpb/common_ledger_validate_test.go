package commonpb

import (
	"errors"
	"testing"

	"github.com/formancehq/ledger/v3/internal/proto"
)

func TestPostingValidateInputPresence(t *testing.T) {
	t.Parallel()
	valid := &Posting{Source: "world", Destination: "users:alice", Amount: &Uint256{}, Asset: "USD"}
	for _, tt := range []struct {
		name    string
		posting *Posting
		field   string
	}{
		{"nil posting", nil, "source"},
		{"empty posting", &Posting{}, "source"},
		{"missing destination", &Posting{Source: "world"}, "destination"},
		{"missing amount", &Posting{Source: "world", Destination: "users:alice", Asset: "USD"}, "amount"},
		{"missing asset", &Posting{Source: "world", Destination: "users:alice", Amount: &Uint256{}}, "asset"},
	} {
		err := tt.posting.ValidateInput()
		var fieldErr *proto.FieldError
		if !errors.As(err, &fieldErr) || fieldErr.Path != tt.field {
			t.Fatalf("%s: expected %s field error, got %v", tt.name, tt.field, err)
		}
	}
	if err := valid.ValidateInput(); err != nil {
		t.Fatalf("explicit zero must pass: %v", err)
	}
}

func TestPreparedQueryValidateInputTarget(t *testing.T) {
	t.Parallel()
	for _, target := range []QueryTarget{
		QueryTarget_QUERY_TARGET_ACCOUNTS,
		QueryTarget_QUERY_TARGET_TRANSACTIONS,
		QueryTarget_QUERY_TARGET_LOGS,
	} {
		if err := (&PreparedQuery{Name: "q", Target: target}).ValidateInputLocal(); err != nil {
			t.Errorf("valid target %v: %v", target, err)
		}
	}
	for _, target := range []QueryTarget{QueryTarget_QUERY_TARGET_AUDIT, QueryTarget(999)} {
		err := (&PreparedQuery{Name: "q", Target: target}).ValidateInputLocal()
		var typed *proto.PreparedQueryTargetUnsupported
		if !errors.As(err, &typed) || typed.Path != "target" || typed.Rule != "allowed_enum_values" {
			t.Errorf("invalid target %v: expected typed target error, got %v", target, err)
		}
	}
}
