package grpc

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestGRPCPublicInternalDetails(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		err     domain.Describable
		message string
	}{
		{"index", &domain.ErrIndexInconsistent{Index: "private-index", Detail: "reading /private/pebble: secret failure"}, "index is inconsistent"},
		{"coverage", &state.ErrCoverageMiss{Attribute: "private-attribute", CanonicalHex: "deadbeef", IDHex: "0102", RaftIndex: 42}, "preload coverage miss"},
	} {
		for _, wrapped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/wrapped=%t", tc.name, wrapped), func(t *testing.T) {
				t.Parallel()
				var err error = tc.err
				if wrapped {
					err = fmt.Errorf("private wrapper: %w", &domain.BusinessError{Err: tc.err})
				}
				var logs bytes.Buffer
				st := status.Convert(convertToGRPCError(err, logging.NewDefaultLogger(&logs, false, false, false)))
				require.Equal(t, codes.Internal, st.Code())
				require.Equal(t, tc.message, st.Message())
				info := extractErrorInfo(t, st)
				require.Equal(t, tc.err.Reason(), info.GetReason())
				require.Equal(t, errorDomain, info.GetDomain())
				require.Empty(t, info.GetMetadata())
				require.Contains(t, logs.String(), tc.err.Error())
				require.Contains(t, logs.String(), "correlation_id")
			})
		}
	}
}

func TestGRPCPublicDetailsExcludeNumscriptDiagnostics(t *testing.T) {
	t.Parallel()
	err := &domain.ErrNumscriptRuntime{Detail: "negative posting amount"}
	st := status.Convert(convertToGRPCError(&domain.BusinessError{Err: err}, logging.Testing()))
	require.Equal(t, codes.Internal, st.Code())
	require.Equal(t, "numscript runtime", st.Message())
	info := extractErrorInfo(t, st)
	require.Equal(t, domain.ErrReasonNumscriptRuntime, info.GetReason())
	require.Empty(t, info.GetMetadata())
}

func TestGRPCNumscriptCompileCapacityDetails(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		resource string
		limit    uint64
		message  string
	}{
		{"string_registers", 255, `numscript compile capacity exceeded: limit="255", resource="string_registers"`},
		{"instructions", 65535, `numscript compile capacity exceeded: limit="65535", resource="instructions"`},
	} {
		t.Run(tc.resource, func(t *testing.T) {
			t.Parallel()
			err := &domain.ErrNumscriptCompile{
				Detail:  "register bank overflow: private diagnostic",
				Details: numscriptCapacityDetails(tc.resource, tc.limit),
			}
			st := status.Convert(convertToGRPCError(&domain.BusinessError{Err: err}, logging.Testing()))
			require.Equal(t, codes.InvalidArgument, st.Code())
			require.Equal(t, tc.message, st.Message())
			info := extractErrorInfo(t, st)
			require.Equal(t, domain.ErrReasonNumscriptCompileError, info.GetReason())
			require.Equal(t, map[string]string{"resource": tc.resource, "limit": strconv.FormatUint(tc.limit, 10)}, info.GetMetadata())
		})
	}
}

func numscriptCapacityDetails(resource string, limit uint64) *commonpb.FailureDetails {
	return &commonpb.FailureDetails{Kind: &commonpb.FailureDetails_NumscriptCompileCapacityExceeded{
		NumscriptCompileCapacityExceeded: &commonpb.NumscriptCompileCapacityExceededDetails{Resource: &resource, Limit: &limit},
	}}
}
