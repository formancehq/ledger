package grpcerr

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
)

func TestSigningStatusRoundTrip(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err    error
		code   codes.Code
		kind   ledgerproto.ErrorKind
		reason string
	}{
		{signing.ErrMissingSignature, codes.Unauthenticated, ledgerproto.KindUnauthenticated, SigningReasonMissingSignature},
		{signing.ErrInvalidSignature, codes.PermissionDenied, ledgerproto.KindPermissionDenied, SigningReasonInvalidSignature},
		{signing.ErrUnknownKeyID, codes.PermissionDenied, ledgerproto.KindPermissionDenied, SigningReasonUnknownKeyID},
	} {
		t.Run(tc.err.Error(), func(t *testing.T) {
			t.Parallel()
			original := fmt.Errorf("verification: %w", tc.err)
			st := SigningStatus(original)
			require.NotNil(t, st)
			require.Equal(t, tc.code, st.Code())
			require.Equal(t, original.Error(), st.Message())
			decoded := FromStatusError(st.Err())
			classified, ok := errors.AsType[domain.Classifiable](decoded)
			require.True(t, ok)
			require.Equal(t, tc.kind, classified.Kind())
			require.Equal(t, st.Proto(), OriginalStatus(fmt.Errorf("routing: %w", decoded)).Proto())
			for _, err := range []error{original, fmt.Errorf("routing: %w", decoded)} {
				reason, ok := SigningReason(err)
				require.True(t, ok)
				require.Equal(t, tc.reason, reason)
			}
		})
	}
	require.Nil(t, SigningStatus(errors.New("unrelated")))
	_, ok := SigningReason(errors.New("unrelated"))
	require.False(t, ok)
}

func TestSigningStatusDoesNotReclassifyTransportFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code           codes.Code
		domain, reason string
	}{
		{codes.Unauthenticated, "", ""}, {codes.PermissionDenied, "", ""},
		{codes.PermissionDenied, "another-service", "INVALID_SIGNATURE"},
		{codes.Internal, "ledger.signing", "INVALID_SIGNATURE"},
		{codes.PermissionDenied, "ledger.signing", "UNKNOWN_REASON"},
		{codes.PermissionDenied, "ledger.signing", "MISSING_SIGNATURE"},
		{codes.Unauthenticated, "ledger.signing", "INVALID_SIGNATURE"},
		{codes.Unauthenticated, "ledger.signing", "UNKNOWN_KEY_ID"},
	} {
		t.Run(fmt.Sprint(tc), func(t *testing.T) {
			t.Parallel()
			st := status.New(tc.code, "private peer credentials")
			if tc.domain != "" {
				var err error
				st, err = st.WithDetails(&errdetails.ErrorInfo{Domain: tc.domain, Reason: tc.reason})
				require.NoError(t, err)
			}
			decoded := FromStatusError(st.Err())
			_, ok := errors.AsType[domain.Classifiable](decoded)
			require.False(t, ok)
			require.Nil(t, OriginalStatus(decoded))
			_, ok = SigningReason(decoded)
			require.False(t, ok)
		})
	}
}
