package grpc

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	validationproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

func TestApplyRejectsUnsupportedResponseAlgorithmBeforeExecution(t *testing.T) {
	t.Parallel()
	impl := &BucketServiceServerImpl{}
	_, err := impl.apply(t.Context(), &servicepb.ApplyRequest{
		ResponseSignatureAlgorithm: signaturepb.Algorithm(1),
	}, new(int))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestDiscoveryKeepsLegacyEd25519KeyAndListsAlgorithms(t *testing.T) {
	t.Parallel()
	signer := signing.NewResponseSigner(make([]byte, 32))
	impl := &BucketServiceServerImpl{responseSigners: map[signaturepb.Algorithm]signing.ResponseSigningKey{
		signaturepb.Algorithm_ALGORITHM_ED25519: signer,
	}}
	response, err := impl.Discovery(t.Context(), &servicepb.DiscoveryRequest{})
	require.NoError(t, err)
	require.Len(t, response.GetResponseSigningKeys(), 1)
	require.Equal(t, signer.KeyID(), response.GetResponseSigningKeys()[0].GetKeyId())
}

func TestInspectIndexGeneratedMetadataKeyValidation(t *testing.T) {
	t.Parallel()
	req := &servicepb.InspectIndexRequest{Ledger: "ledger"}
	_, err := (&BucketServiceServerImpl{}).InspectIndex(context.Background(), req)
	var fieldErr *validationproto.FieldError
	require.ErrorAs(t, err, &fieldErr)
	require.Equal(t, "metadata_key", fieldErr.Path)
	require.Equal(t, "non_zero", fieldErr.Rule)
	require.Equal(t, "METADATA_KEY_REQUIRED", fieldErr.Code)
	require.True(t, errors.Is(err, domain.ErrMetadataKeyRequired))
}

// TestAdoptForwardedSnapshotIfTrusted_TrustsClusterInternal verifies that
// when the request authenticated via the cluster-secret (peer-to-peer trust
// boundary), the leader picks up the forwarded caller snapshot so the audit
// entry can attribute the write to the original user (regression for #362 /
// EN-1079).
func TestAdoptForwardedSnapshotIfTrusted_TrustsClusterInternal(t *testing.T) {
	t.Parallel()

	snapshot := &commonpb.CallerSnapshot{
		Principal: &commonpb.CallerSnapshot_Authenticated{
			Authenticated: &commonpb.AuthenticatedCaller{
				Identity: &commonpb.CallerIdentity{
					Subject: "alice",
					Source:  &commonpb.CallerIdentity_Issuer{Issuer: "https://idp.example.com"},
				},
				Scopes: []string{"ledger:WriteTransaction"},
			},
		},
	}
	req := &servicepb.ApplyRequest{ForwardedCallerSnapshot: snapshot}
	impl := &BucketServiceServerImpl{logger: testLogger()}

	ctx := internalauth.WithClusterInternal(context.Background(), true)
	out, err := impl.adoptForwardedSnapshotIfTrusted(ctx, req)

	require.NoError(t, err)
	adopted := internalauth.ForwardedSnapshotFromContext(out)
	require.Equal(t, snapshot, adopted)
	require.NotSame(t, snapshot, adopted)
}

func TestAdoptForwardedSnapshotIfTrusted_RejectsMalformedTrustedSnapshot(t *testing.T) {
	t.Parallel()

	req := &servicepb.ApplyRequest{ForwardedCallerSnapshot: &commonpb.CallerSnapshot{
		Principal: &commonpb.CallerSnapshot_Authenticated{
			Authenticated: &commonpb.AuthenticatedCaller{Identity: &commonpb.CallerIdentity{Subject: "alice"}},
		},
	}}
	impl := &BucketServiceServerImpl{logger: testLogger()}
	ctx := internalauth.WithClusterInternal(context.Background(), true)

	out, err := impl.adoptForwardedSnapshotIfTrusted(ctx, req)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Nil(t, internalauth.ForwardedSnapshotFromContext(out))
}

// TestAdoptForwardedSnapshotIfTrusted_RejectsFromRegularClient verifies that a
// regular (non-cluster-internal) client cannot spoof the audit identity by
// setting forwarded_caller. A forwarded snapshot on an untrusted channel is
// rejected loudly rather than silently dropped, so a cluster-secret
// misconfiguration surfaces instead of corrupting the audit trail.
func TestAdoptForwardedSnapshotIfTrusted_RejectsFromRegularClient(t *testing.T) {
	t.Parallel()

	req := &servicepb.ApplyRequest{
		ForwardedCallerSnapshot: &commonpb.CallerSnapshot{
			Principal: &commonpb.CallerSnapshot_Authenticated{
				Authenticated: &commonpb.AuthenticatedCaller{
					Identity: &commonpb.CallerIdentity{Subject: "attacker"},
				},
			},
		},
	}
	impl := &BucketServiceServerImpl{logger: testLogger()}

	out, err := impl.adoptForwardedSnapshotIfTrusted(context.Background(), req)

	require.Equal(t, codes.PermissionDenied, status.Code(err),
		"a forwarded snapshot on a non-cluster-internal channel must be rejected")
	require.Nil(t, internalauth.ForwardedSnapshotFromContext(out),
		"the untrusted forwarded snapshot must not be adopted")
}

// TestAdoptForwardedSnapshotIfTrusted_AllowsClusterCallerWithoutSnapshot verifies
// that cluster-secret authentication alone does not imply a follower-forwarded
// request: operator reconciliation also uses the secret for direct writes.
func TestAdoptForwardedSnapshotIfTrusted_AllowsClusterCallerWithoutSnapshot(t *testing.T) {
	t.Parallel()

	req := &servicepb.ApplyRequest{}
	impl := &BucketServiceServerImpl{logger: testLogger()}

	ctx := internalauth.WithClusterInternal(context.Background(), true)
	out, err := impl.adoptForwardedSnapshotIfTrusted(ctx, req)
	require.NoError(t, err)
	require.Nil(t, internalauth.ForwardedSnapshotFromContext(out))

	// A direct request has no follower snapshot and resolves its local caller at
	// the admission boundary.
	out, err = impl.adoptForwardedSnapshotIfTrusted(context.Background(), req)
	require.NoError(t, err)
	require.Nil(t, internalauth.ForwardedSnapshotFromContext(out))
}
