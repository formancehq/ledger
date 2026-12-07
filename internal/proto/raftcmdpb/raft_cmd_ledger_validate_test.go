package raftcmdpb

import (
	"errors"
	"testing"

	"github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestUpdatePreparedQueryValidateInputTarget(t *testing.T) {
	t.Parallel()
	if err := (&UpdatePreparedQueryOrder{Name: "q"}).ValidateInputLocal(); err != nil {
		t.Errorf("absent target: %v", err)
	}
	for _, value := range []commonpb.QueryTarget{
		commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS,
		commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS,
		commonpb.QueryTarget_QUERY_TARGET_LOGS,
	} {
		target := value
		if err := (&UpdatePreparedQueryOrder{Name: "q", Target: &target}).ValidateInputLocal(); err != nil {
			t.Errorf("valid target %v: %v", target, err)
		}
	}
	for _, target := range []commonpb.QueryTarget{commonpb.QueryTarget_QUERY_TARGET_AUDIT, commonpb.QueryTarget(999)} {
		err := (&UpdatePreparedQueryOrder{Name: "q", Target: &target}).ValidateInputLocal()
		var typed *proto.PreparedQueryTargetUnsupported
		if !errors.As(err, &typed) || typed.Path != "target" || typed.Rule != "allowed_enum_values" {
			t.Errorf("invalid target %v: expected typed target error, got %v", target, err)
		}
	}
}
