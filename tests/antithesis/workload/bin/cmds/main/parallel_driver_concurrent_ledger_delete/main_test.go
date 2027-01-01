package main

import (
	"testing"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/drivertest"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/sdktest"
)

func TestConcurrentLedgerDeleteDriver(t *testing.T) {
	if !assert.Enabled {
		t.Skip("requires enable_antithesis_sdk for SDK emission")
	}
	drivertest.CheckDriver(t, main,
		"write to deleted ledger should return LEDGER_DELETED or LEDGER_NOT_FOUND",
		"concurrent ledger delete: post-delete write rejected",
	)
}

func TestPostDeleteWriteVerdicts(t *testing.T) {
	if !assert.Enabled {
		t.Skip("requires enable_antithesis_sdk for SDK emission")
	}
	t.Parallel()

	const (
		reasonCheck = "write to deleted ledger should return LEDGER_DELETED or LEDGER_NOT_FOUND"
		rejected    = "concurrent ledger delete: post-delete write rejected"
		transient   = "concurrent ledger delete: post-delete write inconclusive (transient)"
		accepted    = "write after delete should fail"
	)
	for _, tc := range []struct {
		name   string
		code   codes.Code
		reason string
		want   map[string]bool
	}{
		{"deleted", codes.FailedPrecondition, domain.ErrReasonLedgerDeleted, map[string]bool{reasonCheck: true, rejected: true}},
		{"missing ledger", codes.NotFound, domain.ErrReasonLedgerNotFound, map[string]bool{reasonCheck: true, rejected: true}},
		{"other entity", codes.NotFound, domain.ErrReasonTransactionNotFound, map[string]bool{reasonCheck: false}},
		{"missing reason", codes.NotFound, "", map[string]bool{reasonCheck: false}},
		{"maintenance", codes.Unavailable, domain.ErrReasonMaintenanceMode, map[string]bool{transient: true}},
		{"accepted", codes.OK, "", map[string]bool{accepted: false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			events := sdktest.Capture(t, func() {
				st := status.New(tc.code, tc.name)
				if tc.reason != "" {
					var err error
					st, err = st.WithDetails(&errdetails.ErrorInfo{Reason: tc.reason})
					require.NoError(t, err)
				}
				checkPostDeleteWrite(st.Err(), internal.Details{"ledger": "deleted"})
			})
			if events == nil {
				return
			}
			for _, message := range []string{reasonCheck, rejected, transient, accepted} {
				if condition, ok := tc.want[message]; ok {
					require.Equal(t, condition, sdktest.Find(t, events, message).Condition)
				} else {
					sdktest.Absent(t, events, message)
				}
			}
		})
	}
}
