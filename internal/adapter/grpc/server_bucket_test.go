package grpc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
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

func TestAggregateVolumesDeadlineStartsAtIngress(t *testing.T) {
	t.Parallel()

	controller := NewMockController(gomock.NewController(t))
	controller.EXPECT().AggregateVolumes(gomock.Any(), "ledger", gomock.Any(), query.AggregateOptions{}).DoAndReturn(
		func(ctx context.Context, _ string, _ *commonpb.QueryFilter, _ query.AggregateOptions) (*commonpb.AggregateResult, error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.LessOrEqual(t, time.Until(deadline), ctrl.MaxAggregateVolumesDuration)
			require.NoError(t, ctx.Err())

			return &commonpb.AggregateResult{}, nil
		},
	)
	server := &BucketServiceServerImpl{ctrl: controller}
	_, err := server.AggregateVolumes(t.Context(), &servicepb.AggregateVolumesRequest{Ledger: "ledger"})
	require.NoError(t, err)
}

func TestBatchAggregateVolumesDeadlineStartsAtIngress(t *testing.T) {
	t.Parallel()
	items := []*servicepb.AggregateVolumesItem{{Ledger: "ledger"}}
	for _, earlierCallerDeadline := range []bool{false, true} {
		t.Run(map[bool]string{false: "server limit", true: "earlier caller deadline"}[earlierCallerDeadline], func(t *testing.T) {
			t.Parallel()
			callerCtx := t.Context()
			var callerDeadline time.Time
			if earlierCallerDeadline {
				var cancel context.CancelFunc
				callerCtx, cancel = context.WithTimeout(callerCtx, 5*time.Second)
				defer cancel()
				callerDeadline, _ = callerCtx.Deadline()
			}
			controller := NewMockController(gomock.NewController(t))
			controller.EXPECT().BatchAggregateVolumes(gomock.Any(), items).DoAndReturn(
				func(ctx context.Context, _ []*servicepb.AggregateVolumesItem) (*servicepb.BatchAggregateVolumesResponse, error) {
					deadline, ok := ctx.Deadline()
					require.True(t, ok)
					if earlierCallerDeadline {
						require.Equal(t, callerDeadline, deadline)
					} else {
						remaining := time.Until(deadline)
						require.LessOrEqual(t, remaining, ctrl.MaxBatchAggregateDuration)
						require.Greater(t, remaining, ctrl.MaxBatchAggregateDuration-2*time.Second)
					}

					return &servicepb.BatchAggregateVolumesResponse{}, nil
				},
			)
			server := &BucketServiceServerImpl{ctrl: controller}
			_, err := server.BatchAggregateVolumes(callerCtx, &servicepb.BatchAggregateVolumesRequest{Items: items})
			require.NoError(t, err)
		})
	}
}

func TestBatchAggregateLimitErrorIsTerminal(t *testing.T) {
	t.Parallel()
	callerCtx := t.Context()
	batchCtx, cancel := context.WithDeadline(callerCtx, time.Now().Add(-time.Second))
	defer cancel()
	err := aggregateLimitError(callerCtx, batchCtx, context.DeadlineExceeded, "batch aggregate")
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.Equal(t, codes.DeadlineExceeded, status.Code(convertToGRPCError(err, testLogger())))
}

func TestBatchAggregateVolumesUnsignedNodeClearsForwardedAttestation(t *testing.T) {
	t.Parallel()
	controller := NewMockController(gomock.NewController(t))
	items := []*servicepb.AggregateVolumesItem{{Ledger: "ledger"}}
	controller.EXPECT().BatchAggregateVolumes(gomock.Any(), items).Return(
		&servicepb.BatchAggregateVolumesResponse{
			Results:     []*commonpb.AggregateResult{{}},
			Attestation: &signaturepb.SignedReadAttestation{KeyId: "leader"},
		}, nil,
	)
	server := &BucketServiceServerImpl{ctrl: controller}
	response, err := server.BatchAggregateVolumes(t.Context(), &servicepb.BatchAggregateVolumesRequest{Items: items})
	require.NoError(t, err)
	require.Nil(t, response.GetAttestation())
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
