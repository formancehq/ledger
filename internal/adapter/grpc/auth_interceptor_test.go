package grpc

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/formancehq/go-libs/v5/pkg/authn/oidc"
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	admissionapp "github.com/formancehq/ledger/v3/internal/application/admission"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/grpcprotocol"
)

type authInterceptorBucketServer struct {
	servicepb.UnimplementedBucketServiceServer

	barrierCalls       atomic.Int32
	barrierHasScope    atomic.Bool
	discoveryCalls     atomic.Int32
	listIndexesCalls   atomic.Int32
	getLogCalls        atomic.Int32
	listLogsCalls      atomic.Int32
	subscribeLogsCalls atomic.Int32
	subscribeLogsPanic atomic.Bool
	subscribeLogsFn    func(*servicepb.SubscribeLogsRequest, servicepb.BucketService_SubscribeLogsServer) error
	applyCalls         atomic.Int32
	applyFn            func(context.Context, *servicepb.ApplyRequest) (*domain.ApplyResult, error)
}

func TestRejectDirectClusterSecret(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer peer",
		"x-ledger-peer-forward", "apply",
	))
	err := rejectDirectClusterSecret(ctx, internalauth.AuthConfig{ClusterSecret: "peer"})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	duplicate := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer cluster-secret",
		"authorization", "Bearer unrelated",
	))
	require.Equal(t, codes.Unauthenticated, status.Code(rejectDirectClusterSecret(duplicate, internalauth.AuthConfig{ClusterSecret: "cluster-secret"})))
}

func TestPeerCredentialUsesDedicatedTransportMetadata(t *testing.T) {
	t.Parallel()

	cfg := internalauth.AuthConfig{Enabled: true, ClusterSecret: "cluster-secret"}

	legacy := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer cluster-secret",
	))
	require.Equal(t, codes.Unauthenticated, status.Code(requirePeerCredential(legacy, cfg)))

	peer := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		transport.PeerAuthMetadataKey, "Bearer cluster-secret",
	))
	require.NoError(t, requirePeerCredential(peer, cfg))

	for _, value := range []string{
		"INVALID cluster-secret",
		"Bearer",
		"Bearer ",
		"Bearer cluster-secret extra",
	} {
		malformed := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
			transport.PeerAuthMetadataKey, value,
		))
		require.Equal(t, codes.Unauthenticated, status.Code(requirePeerCredential(malformed, cfg)), value)
	}
}

func TestPeerCredentialDuringOptionalTLSMigration(t *testing.T) {
	t.Parallel()
	cfg := internalauth.AuthConfig{ClusterSecret: "cluster-secret"}
	plaintext := context.Background()
	require.NoError(t, requirePeerCredential(plaintext, cfg))
	require.False(t, peerUsesTLS(plaintext))

	tlsContext := peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{}})
	require.Equal(t, codes.Unauthenticated, status.Code(requirePeerCredential(tlsContext, cfg)))
	authenticated := metadata.NewIncomingContext(tlsContext, metadata.Pairs(
		transport.PeerAuthMetadataKey, "Bearer cluster-secret",
	))
	require.NoError(t, requirePeerCredential(authenticated, cfg))
	require.True(t, peerUsesTLS(authenticated))
}

func TestPeerInterceptorTrustRequiresTLS(t *testing.T) {
	cfg := internalauth.AuthConfig{Enabled: true, ClusterSecret: "cluster-secret"}
	interceptor := authUnaryInterceptor(cfg, true)
	info := &ggrpc.UnaryServerInfo{FullMethod: "/ledger.BucketService/Barrier"}
	for _, tc := range []struct {
		name        string
		ctx         context.Context
		wantTrusted bool
	}{
		{name: "plaintext", ctx: context.Background()},
		{name: "tls", ctx: peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{}}), wantTrusted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := metadata.NewIncomingContext(tc.ctx, metadata.Pairs(transport.PeerAuthMetadataKey, "Bearer cluster-secret"))
			called := false
			_, err := interceptor(ctx, &servicepb.BarrierRequest{}, info, func(ctx context.Context, _ any) (any, error) {
				called = true
				require.True(t, internalauth.IsClusterInternal(ctx))

				return nil, nil
			})
			if tc.wantTrusted {
				require.NoError(t, err)
				require.True(t, called)
			} else {
				require.Equal(t, codes.Unauthenticated, status.Code(err))
				require.False(t, called)
			}
		})
	}
}

func TestPeerInterceptorDistinguishesAnonymousFromInternal(t *testing.T) {
	cfg := internalauth.AuthConfig{
		Enabled: true, ClusterSecret: "cluster-secret",
		ScopeMapping: internalauth.ScopeMapping{internalauth.ScopeMappingAnonymousKey: {internalauth.ScopeOpsRead}},
	}
	interceptor := authUnaryInterceptor(cfg, true)
	info := &ggrpc.UnaryServerInfo{FullMethod: "/ledger.BucketService/Barrier"}
	tlsContext := peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{}})
	for _, tc := range []struct {
		name         string
		metadata     metadata.MD
		wantWrite    bool
		wantError    codes.Code
		wantExecuted bool
	}{
		{name: "anonymous", metadata: metadata.Pairs(transport.PeerAuthMetadataKey, "Bearer cluster-secret", transport.ForwardedAnonymousMetadataKey, "true"), wantExecuted: true},
		{name: "internal", metadata: metadata.Pairs(transport.PeerAuthMetadataKey, "Bearer cluster-secret"), wantWrite: true, wantExecuted: true},
		{name: "conflicting caller", metadata: metadata.Pairs(transport.PeerAuthMetadataKey, "Bearer cluster-secret", transport.ForwardedAnonymousMetadataKey, "true", "authorization", "Bearer user-jwt"), wantError: codes.Unauthenticated},
		{name: "duplicate marker", metadata: metadata.Pairs(transport.PeerAuthMetadataKey, "Bearer cluster-secret", transport.ForwardedAnonymousMetadataKey, "true", transport.ForwardedAnonymousMetadataKey, "true"), wantError: codes.Unauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := metadata.NewIncomingContext(tlsContext, tc.metadata)
			executed := false
			_, err := interceptor(ctx, &servicepb.BarrierRequest{}, info, func(ctx context.Context, _ any) (any, error) {
				executed = true
				require.True(t, internalauth.IsClusterInternal(ctx))
				require.Equal(t, tc.wantWrite, internalauth.HasScope(internalauth.ExpandedScopesFromContext(ctx), internalauth.ScopeTransactionsWrite))

				return nil, nil
			})
			require.Equal(t, tc.wantError, status.Code(err))
			require.Equal(t, tc.wantExecuted, executed)
		})
	}
}

func TestOptionalPlaintextPeerDoesNotGainForwardingTrust(t *testing.T) {
	cfg := internalauth.AuthConfig{ClusterSecret: "cluster-secret"}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(transport.PeerAuthMetadataKey, "Bearer cluster-secret"))
	interceptor := authUnaryInterceptor(cfg, true)
	_, err := interceptor(ctx, &servicepb.BarrierRequest{}, &ggrpc.UnaryServerInfo{FullMethod: "/ledger.BucketService/Barrier"},
		func(ctx context.Context, _ any) (any, error) {
			require.False(t, internalauth.IsClusterInternal(ctx))

			return nil, nil
		})
	require.NoError(t, err)
}

func TestPlaintextPeerRejectsForwardedAnonymousCaller(t *testing.T) {
	cfg := internalauth.AuthConfig{
		Enabled:       true,
		ClusterSecret: "cluster-secret",
		ScopeMapping: internalauth.ScopeMapping{
			internalauth.ScopeMappingAnonymousKey: {internalauth.ScopeOpsRead},
		},
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		transport.PeerAuthMetadataKey, "Bearer cluster-secret",
		transport.ForwardedAnonymousMetadataKey, "true",
	))
	// The credential itself is accepted: rejection must come from the missing
	// trusted TLS peer boundary, before anonymous scopes authorize Barrier.
	require.NoError(t, requirePeerCredential(ctx, cfg))
	called := false
	_, err := authUnaryInterceptor(cfg, true)(ctx, &servicepb.BarrierRequest{},
		&ggrpc.UnaryServerInfo{FullMethod: "/ledger.BucketService/Barrier"},
		func(context.Context, any) (any, error) {
			called = true

			return nil, nil
		})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.False(t, called)
}

func TestPeerStreamTrustRequiresTLS(t *testing.T) {
	cfg := internalauth.AuthConfig{Enabled: true, ClusterSecret: "cluster-secret"}
	interceptor := authStreamInterceptor(cfg, true, defaultStreamAuthRegistry(), noopLogger{})
	info := &ggrpc.StreamServerInfo{FullMethod: "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo"}
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		trusted bool
	}{
		{name: "plaintext", ctx: context.Background()},
		{name: "tls", ctx: peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{}}), trusted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := metadata.NewIncomingContext(tc.ctx, metadata.Pairs(transport.PeerAuthMetadataKey, "Bearer cluster-secret"))
			called := false
			err := interceptor(nil, &authTestServerStream{ctx: ctx}, info, func(_ any, stream ggrpc.ServerStream) error {
				called = true
				require.Equal(t, tc.trusted, internalauth.IsClusterInternal(stream.Context()))

				return nil
			})
			require.NoError(t, err)
			require.True(t, called)
		})
	}
}

func TestBearerTokenFromGRPCContextRejectsAmbiguousAuthorization(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer first",
		"authorization", "Bearer second",
	))

	_, _, err := internalauth.BearerTokenFromGRPCContext(ctx)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

type authTestServerStream struct{ ctx context.Context }

func (s *authTestServerStream) SetHeader(metadata.MD) error  { return nil }
func (s *authTestServerStream) SendHeader(metadata.MD) error { return nil }
func (s *authTestServerStream) SetTrailer(metadata.MD)       {}
func (s *authTestServerStream) Context() context.Context     { return s.ctx }
func (s *authTestServerStream) SendMsg(any) error            { return nil }
func (s *authTestServerStream) RecvMsg(any) error            { return nil }

func TestAuthStreamInterceptorGuardsInfrastructureMethodsOnPeerListener(t *testing.T) {
	interceptor := authStreamInterceptor(internalauth.AuthConfig{Enabled: true, ClusterSecret: "cluster-secret"}, true, defaultStreamAuthRegistry(), noopLogger{})
	info := &ggrpc.StreamServerInfo{FullMethod: "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo"}
	called := false
	handler := func(any, ggrpc.ServerStream) error {
		called = true

		return nil
	}

	err := interceptor(nil, &authTestServerStream{ctx: context.Background()}, info, handler)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.False(t, called)

	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(transport.PeerAuthMetadataKey, "Bearer cluster-secret"))
	err = interceptor(nil, &authTestServerStream{ctx: ctx}, info, handler)
	require.NoError(t, err)
	require.True(t, called)
}

func TestPeerListenerDoesNotTrustSecretlessForwarding(t *testing.T) {
	cfg := internalauth.AuthConfig{Enabled: false, ScopeMapping: internalauth.ScopeMapping{
		internalauth.ScopeMappingAnonymousKey: {internalauth.ScopeOpsRead},
	}}
	interceptor := authUnaryInterceptor(cfg, true)
	info := &ggrpc.UnaryServerInfo{FullMethod: "/ledger.BucketService/Barrier"}
	called := false
	_, err := interceptor(context.Background(), &servicepb.BarrierRequest{}, info, func(ctx context.Context, _ any) (any, error) {
		called = true
		require.False(t, internalauth.IsClusterInternal(ctx))
		_, authErr := internalauth.EvaluateGRPCCredentials(ctx, cfg)
		require.NoError(t, authErr)

		return nil, nil
	})
	require.NoError(t, err)
	require.True(t, called)
}

func (s *authInterceptorBucketServer) Barrier(ctx context.Context, _ *servicepb.BarrierRequest) (*servicepb.BarrierResponse, error) {
	s.barrierCalls.Add(1)
	s.barrierHasScope.Store(internalauth.HasScope(internalauth.ExpandedScopesFromContext(ctx), internalauth.ScopeOpsRead))

	return &servicepb.BarrierResponse{}, nil
}

func (s *authInterceptorBucketServer) Discovery(context.Context, *servicepb.DiscoveryRequest) (*servicepb.DiscoveryResponse, error) {
	s.discoveryCalls.Add(1)

	return &servicepb.DiscoveryResponse{}, nil
}

func (s *authInterceptorBucketServer) ListIndexes(*servicepb.ListIndexesRequest, servicepb.BucketService_ListIndexesServer) error {
	s.listIndexesCalls.Add(1)

	return nil
}

func (s *authInterceptorBucketServer) GetLog(context.Context, *servicepb.GetLogRequest) (*commonpb.Log, error) {
	s.getLogCalls.Add(1)

	return &commonpb.Log{}, nil
}

func (s *authInterceptorBucketServer) ListLogs(*servicepb.ListLogsRequest, servicepb.BucketService_ListLogsServer) error {
	s.listLogsCalls.Add(1)

	return nil
}

func (s *authInterceptorBucketServer) SubscribeLogs(req *servicepb.SubscribeLogsRequest, stream servicepb.BucketService_SubscribeLogsServer) error {
	s.subscribeLogsCalls.Add(1)
	if s.subscribeLogsPanic.Load() {
		panic("sensitive subscription panic")
	}
	if s.subscribeLogsFn != nil {
		return s.subscribeLogsFn(req, stream)
	}

	return nil
}

func (s *authInterceptorBucketServer) Apply(ctx context.Context, req *servicepb.ApplyRequest) (*servicepb.ApplyResponse, error) {
	s.applyCalls.Add(1)
	if s.applyFn != nil {
		if _, err := s.applyFn(ctx, req); err != nil {
			return nil, err
		}
	}

	return &servicepb.ApplyResponse{}, nil
}

func TestAuthInterceptorsEnforcePoliciesBeforeGeneratedHandlers(t *testing.T) {
	t.Parallel()

	cfg := internalauth.AuthConfig{
		Enabled: true,
		ScopeMapping: internalauth.ScopeMapping{
			internalauth.ScopeMappingAnonymousKey: {internalauth.ScopeLedgersRead},
		},
	}
	server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, cfg)

	_, err := client.Barrier(context.Background(), &servicepb.BarrierRequest{})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Zero(t, server.barrierCalls.Load(), "fixed-scope denial must precede handler invocation")

	stream, err := client.ListIndexes(context.Background(), &servicepb.ListIndexesRequest{
		Scope:  servicepb.ListIndexesRequest_SCOPE_LEDGER,
		Ledger: "main",
	})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Zero(t, server.listIndexesCalls.Load(), "fixed-scope denial must precede handler invocation")

	stream, err = client.ListIndexes(context.Background(), &servicepb.ListIndexesRequest{
		Scope: servicepb.ListIndexesRequest_SCOPE_ALL,
	})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Zero(t, server.listIndexesCalls.Load(), "fixed-scope denial must precede handler invocation")

	invalidToken := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer invalid")
	_, err = client.Discovery(invalidToken, &servicepb.DiscoveryRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 1, server.discoveryCalls.Load(), "public methods must bypass credential evaluation")
}

func TestIndexStatusRequiresIndexesRead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		scope internalauth.Scope
		want  codes.Code
	}{
		{"index read", internalauth.ScopeIndexesRead, codes.Unimplemented},
		{"ops read is insufficient", internalauth.ScopeOpsRead, codes.Unauthenticated},
		{"ledger read remains insufficient", internalauth.ScopeLedgersRead, codes.Unauthenticated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(tc.scope))
			_, err := client.GetIndexStatus(context.Background(), &servicepb.GetIndexStatusRequest{})
			require.Equal(t, tc.want, status.Code(err))
		})
	}
}

func TestReadIndexesCoversBothListIndexesViews(t *testing.T) {
	t.Parallel()
	server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(internalauth.ScopeIndexesRead))
	for _, req := range []*servicepb.ListIndexesRequest{
		{Scope: servicepb.ListIndexesRequest_SCOPE_LEDGER, Ledger: "main"},
		{Scope: servicepb.ListIndexesRequest_SCOPE_ALL},
		{Scope: servicepb.ListIndexesRequest_SCOPE_BUCKET},
	} {
		stream, err := client.ListIndexes(context.Background(), req)
		require.NoError(t, err)
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
	require.EqualValues(t, 3, server.listIndexesCalls.Load())
}

func TestLegacyReadScopesCannotAccessIndexRPCs(t *testing.T) {
	t.Parallel()
	for _, scope := range []internalauth.Scope{internalauth.ScopeLedgersRead, internalauth.ScopeOpsRead} {
		t.Run(string(scope), func(t *testing.T) {
			t.Parallel()
			server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(scope))
			for _, ledger := range []string{"main", ""} {
				_, err := client.GetIndex(context.Background(), &servicepb.GetIndexRequest{Ledger: ledger})
				require.Equal(t, codes.Unauthenticated, status.Code(err))
				_, err = client.GetIndexEntryStatus(context.Background(), &servicepb.GetIndexEntryStatusRequest{Ledger: ledger})
				require.Equal(t, codes.Unauthenticated, status.Code(err))
			}
			for _, request := range []*servicepb.ListIndexesRequest{
				{Scope: servicepb.ListIndexesRequest_SCOPE_LEDGER, Ledger: "main"},
				{Scope: servicepb.ListIndexesRequest_SCOPE_ALL},
				{Scope: servicepb.ListIndexesRequest_SCOPE_BUCKET},
			} {
				stream, err := client.ListIndexes(context.Background(), request)
				require.NoError(t, err)
				_, err = stream.Recv()
				require.Equal(t, codes.Unauthenticated, status.Code(err))
			}
			require.Zero(t, server.listIndexesCalls.Load())
		})
	}
}

func TestAuthInterceptorAllowsFixedScopeAndEnrichesContext(t *testing.T) {
	t.Parallel()

	cfg := internalauth.AuthConfig{
		Enabled: true,
		ScopeMapping: internalauth.ScopeMapping{
			internalauth.ScopeMappingAnonymousKey: {internalauth.ScopeOpsRead},
		},
	}
	server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, cfg)

	_, err := client.Barrier(context.Background(), &servicepb.BarrierRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 1, server.barrierCalls.Load())
	require.True(t, server.barrierHasScope.Load())
}

func TestQueryProfileClockIncludesInterceptorWork(t *testing.T) {
	t.Parallel()

	const interceptorDelay = time.Hour
	var profile *query.QueryProfile

	clock := queryProfileClockUnaryInterceptorAt(noopLogger{}, time.Second, func() time.Time {
		return time.Now().Add(-interceptorDelay)
	})
	_, err := clock(context.Background(), nil, &ggrpc.UnaryServerInfo{}, func(ctx context.Context, _ any) (any, error) {
		_, profile = withTransportQueryProfile(ctx)
		profile.Finish()

		return nil, nil
	})
	require.NoError(t, err)
	require.NotNil(t, profile)
	require.GreaterOrEqual(t, profile.ServerDuration, interceptorDelay)
}

func TestProfiledRPCAuthDenialsEmitRequestedProfileThroughServerChain(t *testing.T) {
	t.Parallel()

	_, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig())
	ctx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(metadataKeyQueryProfile, "true"))

	t.Run("unary", func(t *testing.T) {
		var trailer metadata.MD
		_, err := client.AggregateVolumes(ctx, &servicepb.AggregateVolumesRequest{}, ggrpc.Trailer(&trailer))
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.NotEmpty(t, trailer.Get(metadataKeyQueryProfileResult))
	})

	t.Run("unprofiled unary", func(t *testing.T) {
		var trailer metadata.MD
		_, err := client.Barrier(ctx, &servicepb.BarrierRequest{}, ggrpc.Trailer(&trailer))
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.NotEmpty(t, trailer.Get(metadataKeyQueryProfileResult))
	})

	t.Run("stream", func(t *testing.T) {
		stream, err := client.ListTransactions(ctx, &servicepb.ListTransactionsRequest{})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.NotEmpty(t, stream.Trailer().Get(metadataKeyQueryProfileResult))
	})
}

func newAuthInterceptorServer(t *testing.T, mode ServiceAuthPolicy, cfg internalauth.AuthConfig) (*authInterceptorBucketServer, servicepb.BucketServiceClient) {
	t.Helper()

	server, client, _ := newAuthInterceptorServerWithConn(t, mode, cfg)

	return server, client
}

func newAuthInterceptorServerWithConn(t *testing.T, mode ServiceAuthPolicy, cfg internalauth.AuthConfig) (*authInterceptorBucketServer, servicepb.BucketServiceClient, *ggrpc.ClientConn) {
	t.Helper()

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server, err := NewServiceServer(mode, cfg, "", 0, noopLogger{}, false, time.Second, nil, true, WithListener(listener))
	require.NoError(t, err)
	implementation := &authInterceptorBucketServer{}
	servicepb.RegisterBucketServiceServer(server.GetServer(), implementation)
	if mode == ServiceAuthPolicyPublic || mode == ServiceAuthPolicyPeer {
		clusterpb.RegisterClusterServiceServer(server.GetServer(), &clusterpb.UnimplementedClusterServiceServer{})
	}
	require.NoError(t, server.Listen())
	go func() { _ = server.Serve() }()
	t.Cleanup(func() { require.NoError(t, server.Stop()) })

	conn, err := ggrpc.NewClient(listener.Addr().String(),
		ggrpc.WithTransportCredentials(insecure.NewCredentials()),
		grpcprotocol.ClientOption(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	return implementation, servicepb.NewBucketServiceClient(conn), conn
}

func TestRestoreServiceDoesNotInstallPublicJWTAuthorization(t *testing.T) {
	t.Parallel()

	server, client := newAuthInterceptorServer(t, ServiceAuthPolicyRestore, internalauth.AuthConfig{Enabled: true})
	_, err := client.Barrier(context.Background(), &servicepb.BarrierRequest{})
	require.NoError(t, err)
	require.EqualValues(t, 1, server.barrierCalls.Load())
}

func TestFixedPolicyCredentialModes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		cfg      internalauth.AuthConfig
		ctx      context.Context
		wantCode codes.Code
	}{
		{
			name:     "missing credentials",
			cfg:      anonymousAuthConfig(),
			ctx:      context.Background(),
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "wrong anonymous scope",
			cfg:      anonymousAuthConfig(internalauth.ScopeAccountsRead),
			ctx:      context.Background(),
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "required anonymous scope",
			cfg:      anonymousAuthConfig(internalauth.ScopeOpsRead),
			ctx:      context.Background(),
			wantCode: codes.OK,
		},
		{
			name:     "authentication disabled",
			cfg:      internalauth.AuthConfig{},
			ctx:      context.Background(),
			wantCode: codes.OK,
		},
		{
			name: "cluster secret is rejected on direct service API",
			cfg:  internalauth.AuthConfig{Enabled: true, ClusterSecret: "cluster-secret"},
			ctx: metadata.AppendToOutgoingContext(
				context.Background(), "authorization", "Bearer cluster-secret",
			),
			wantCode: codes.Unauthenticated,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, test.cfg)
			_, err := client.Barrier(test.ctx, &servicepb.BarrierRequest{})
			require.Equal(t, test.wantCode, status.Code(err))
			if test.wantCode == codes.OK {
				require.EqualValues(t, 1, server.barrierCalls.Load())
			} else {
				require.Zero(t, server.barrierCalls.Load())
			}
		})
	}
}

func TestFixedPolicyValidTokenWithoutScopeReturnsPermissionDenied(t *testing.T) {
	t.Parallel()

	cfg, incoming := mutationAuthContext(t)
	md, ok := metadata.FromIncomingContext(incoming)
	require.True(t, ok)
	ctx := metadata.NewOutgoingContext(context.Background(), md)
	server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, cfg)

	_, err := client.Barrier(ctx, &servicepb.BarrierRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Zero(t, server.barrierCalls.Load())
}

func TestListLogsAndGetLogKeepDistinctFixedScopes(t *testing.T) {
	t.Parallel()
	t.Run("ledger read alone cannot list logs", func(t *testing.T) {
		t.Parallel()
		server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(internalauth.ScopeLedgersRead))
		stream, err := client.ListLogs(context.Background(), &servicepb.ListLogsRequest{})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.Zero(t, server.listLogsCalls.Load())
	})

	t.Run("logs read lists logs but cannot fetch a bucket log", func(t *testing.T) {
		t.Parallel()

		server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(internalauth.ScopeLogsRead))
		stream, err := client.ListLogs(context.Background(), &servicepb.ListLogsRequest{})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
		require.EqualValues(t, 1, server.listLogsCalls.Load())

		_, err = client.GetLog(context.Background(), &servicepb.GetLogRequest{})
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.Zero(t, server.getLogCalls.Load())
	})

	t.Run("ops read fetches a bucket log but cannot list ledger logs", func(t *testing.T) {
		t.Parallel()

		server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(internalauth.ScopeOpsRead))
		_, err := client.GetLog(context.Background(), &servicepb.GetLogRequest{})
		require.NoError(t, err)
		require.EqualValues(t, 1, server.getLogCalls.Load())

		stream, err := client.ListLogs(context.Background(), &servicepb.ListLogsRequest{})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.Zero(t, server.listLogsCalls.Load())
	})
}

func TestSubscribeLogsRequiresBearerEvenWithAnonymousReadLogs(t *testing.T) {
	t.Parallel()
	_, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(internalauth.ScopeLogsRead))
	stream, err := client.SubscribeLogs(context.Background(), &servicepb.SubscribeLogsRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestSubscribeLogsRequiresReadLogsFromValidBearer(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		grantLogs bool
		wantCode  codes.Code
		wantCalls int32
	}{
		{name: "valid bearer without ReadLogs", wantCode: codes.PermissionDenied},
		{name: "valid bearer with ReadLogs", grantLogs: true, wantCode: codes.OK, wantCalls: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg, incoming := mutationAuthContext(t)
			if test.grantLogs {
				cfg.ScopeMapping[string(internalauth.ScopeClusterWrite)] = []internalauth.Scope{internalauth.ScopeLogsRead}
			}
			md, ok := metadata.FromIncomingContext(incoming)
			require.True(t, ok)
			ctx := metadata.NewOutgoingContext(t.Context(), md)
			server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, cfg)
			stream, err := client.SubscribeLogs(ctx, &servicepb.SubscribeLogsRequest{})
			require.NoError(t, err)
			_, err = stream.Recv()
			if test.wantCode == codes.OK {
				require.ErrorIs(t, err, io.EOF)
			} else {
				require.Equal(t, test.wantCode, status.Code(err))
			}
			require.Equal(t, test.wantCalls, server.subscribeLogsCalls.Load())
		})
	}
}

func TestSubscribeLogsHandlerPanicIsRecovered(t *testing.T) {
	t.Parallel()
	cfg, incoming := mutationAuthContext(t)
	cfg.ScopeMapping[string(internalauth.ScopeClusterWrite)] = []internalauth.Scope{internalauth.ScopeLogsRead}
	md, ok := metadata.FromIncomingContext(incoming)
	require.True(t, ok)
	ctx := metadata.NewOutgoingContext(t.Context(), md)
	server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, cfg)
	server.subscribeLogsPanic.Store(true)

	stream, err := client.SubscribeLogs(ctx, &servicepb.SubscribeLogsRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Internal, status.Code(err))
	require.ErrorContains(t, err, "internal server error (correlation ID:")
	require.NotContains(t, err.Error(), "sensitive subscription panic")
	require.EqualValues(t, 1, server.subscribeLogsCalls.Load())
}

type contextOnlyServerStream struct {
	ggrpc.ServerStream

	ctx context.Context
}

func (s contextOnlyServerStream) Context() context.Context { return s.ctx }

func TestSubscribeLogsUsesValidatedJWTExpirationAsDeadline(t *testing.T) {
	t.Parallel()
	cfg, incoming := mutationAuthContext(t)
	cfg.ScopeMapping[string(internalauth.ScopeClusterWrite)] = []internalauth.Scope{internalauth.ScopeLogsRead}
	called := false
	err := authStreamInterceptor(cfg, false, defaultStreamAuthRegistry(), noopLogger{})(nil, contextOnlyServerStream{ctx: incoming},
		&ggrpc.StreamServerInfo{FullMethod: servicepb.BucketService_SubscribeLogs_FullMethodName, IsServerStream: true},
		func(_ any, stream ggrpc.ServerStream) error {
			called = true
			claims := internalauth.ClaimsFromContext(stream.Context())
			require.NotNil(t, claims)
			deadline, ok := stream.Context().Deadline()
			require.True(t, ok)
			require.Equal(t, claims.GetExpiration().Time, deadline)

			return nil
		})
	require.NoError(t, err)
	require.True(t, called)
}

type blockedInitialRequestStream struct {
	contextOnlyServerStream

	entered  chan struct{}
	released chan struct{}
}

func (s *blockedInitialRequestStream) RecvMsg(any) error {
	close(s.entered)
	<-s.ctx.Done()
	close(s.released)

	return s.ctx.Err()
}

func TestSubscribeLogsJWTExpiryEndsBlockedInitialReceive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg, incoming := mutationAuthContext(t)
		cfg.ScopeMapping[string(internalauth.ScopeClusterWrite)] = []internalauth.Scope{internalauth.ScopeLogsRead}
		transportCtx, cancelTransport := context.WithCancel(incoming)
		defer cancelTransport()
		stream := &blockedInitialRequestStream{
			contextOnlyServerStream: contextOnlyServerStream{ctx: transportCtx},
			entered:                 make(chan struct{}),
			released:                make(chan struct{}),
		}
		result := make(chan error, 1)
		go func() {
			defer cancelTransport() // gRPC closes the transport when the interceptor returns.
			result <- authStreamInterceptor(cfg, false, defaultStreamAuthRegistry(), noopLogger{})(nil, stream,
				&ggrpc.StreamServerInfo{FullMethod: servicepb.BucketService_SubscribeLogs_FullMethodName, IsServerStream: true},
				func(_ any, authorized ggrpc.ServerStream) error {
					return authorized.RecvMsg(&servicepb.SubscribeLogsRequest{})
				})
		}()
		<-stream.entered
		require.Equal(t, codes.DeadlineExceeded, status.Code(<-result))
		synctest.Wait()
		select {
		case <-stream.released:
		default:
			t.Fatal("the initial receive did not exit after the transport closed")
		}
	})
}

func TestSubscribeLogsJWTExpiryClosesInstalledGRPCStreams(t *testing.T) {
	t.Parallel()

	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	const keyID = "subscription-expiry-test"
	cfg := internalauth.AuthConfig{
		Enabled: true,
		KeySet: oidc.NewStaticKeySet(jose.JSONWebKey{
			Key: publicKey, KeyID: keyID, Algorithm: string(jose.EdDSA), Use: "sig",
		}),
		ScopeMapping: internalauth.DefaultMapping("ledger"),
	}
	server, client, conn := newAuthInterceptorServerWithConn(t, ServiceAuthPolicyPublic, cfg)
	expiration := time.Unix(time.Now().Add(6*time.Second).Unix(), 0)
	claims := &oidc.AccessTokenClaims{}
	claims.Subject = "subscription-expiry-client"
	claims.Expiration = oidc.FromTime(oidc.Time(expiration.Unix()).AsTime())
	claims.Scopes = oidc.SpaceDelimitedArray{string(internalauth.ScopeLogsRead)}
	payload, err := json.Marshal(claims)
	require.NoError(t, err)
	signer, err := jose.NewSigner(jose.SigningKey{
		Algorithm: jose.EdDSA,
		Key:       &jose.JSONWebKey{Key: privateKey, KeyID: keyID},
	}, nil)
	require.NoError(t, err)
	signed, err := signer.Sign(payload)
	require.NoError(t, err)
	token, err := signed.CompactSerialize()
	require.NoError(t, err)

	releaseSecond := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseSecond:
		default:
			close(releaseSecond)
		}
	})
	postExpiryAttempt := make(chan error, 1)
	server.subscribeLogsFn = func(_ *servicepb.SubscribeLogsRequest, stream servicepb.BucketService_SubscribeLogsServer) error {
		if err := stream.Send(&commonpb.Log{Sequence: 1}); err != nil {
			return err
		}
		<-releaseSecond
		err := stream.Send(&commonpb.Log{Sequence: 2})
		postExpiryAttempt <- err

		return err
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	stream, err := client.SubscribeLogs(ctx, &servicepb.SubscribeLogsRequest{})
	require.NoError(t, err)
	first, err := stream.Recv()
	require.NoError(t, err)
	require.EqualValues(t, 1, first.GetSequence())
	require.Greater(t, time.Until(expiration), 2*time.Second, "the first response must precede JWT expiry")

	// Open a second real transport stream without sending its initial request.
	// The generated handler remains blocked in RecvMsg until the interceptor
	// closes the transport at the JWT deadline.
	blocked, err := conn.NewStream(ctx, &ggrpc.StreamDesc{ServerStreams: true}, servicepb.BucketService_SubscribeLogs_FullMethodName)
	require.NoError(t, err)
	blockedResult := make(chan error, 1)
	go func() {
		var log commonpb.Log
		blockedResult <- blocked.RecvMsg(&log)
	}()

	_, err = stream.Recv()
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.Equal(t, codes.DeadlineExceeded, status.Code(<-blockedResult))
	require.Less(t, time.Now(), expiration.Add(2*time.Second), "streams must close at JWT expiry, before the client timeout")
	close(releaseSecond)
	select {
	case err := <-postExpiryAttempt:
		require.Error(t, err, "the transport must reject a send after JWT expiry")
	case <-ctx.Done():
		t.Fatal("server did not attempt the post-expiry send")
	}
	_, err = stream.Recv()
	require.Equal(t, codes.DeadlineExceeded, status.Code(err), "a log sent after expiry must not reach the client")
	require.EqualValues(t, 1, server.subscribeLogsCalls.Load())
}

func TestRegisteredStreamAuthHandlerRunsAndCleansUp(t *testing.T) {
	t.Parallel()
	called, cleaned := false, false
	registry, err := newStreamAuthRegistry(StreamAuthHandler{
		FullMethod: servicepb.BucketService_ListLogs_FullMethodName,
		Authorize: func(stream ggrpc.ServerStream, cfg internalauth.AuthConfig, peerOnly bool, policy *commonpb.MethodAuthPolicy) (ggrpc.ServerStream, func(), error) {
			called = true
			authorized, err := authorizeStreamRPC(stream, cfg, peerOnly, policy)

			return authorized, func() { cleaned = true }, err
		},
	})
	require.NoError(t, err)
	interceptor := authStreamInterceptor(anonymousAuthConfig(internalauth.ScopeLogsRead), false, registry, noopLogger{})
	err = interceptor(nil, &authTestServerStream{ctx: context.Background()},
		&ggrpc.StreamServerInfo{FullMethod: servicepb.BucketService_ListLogs_FullMethodName, IsServerStream: true},
		func(_ any, _ ggrpc.ServerStream) error {
			require.True(t, called)
			require.False(t, cleaned)

			return nil
		})
	require.NoError(t, err)
	require.True(t, cleaned)
}

func TestDuplicateStreamAuthHandlerRegistrationFails(t *testing.T) {
	t.Parallel()
	_, err := NewServiceServer(ServiceAuthPolicyPublic, internalauth.AuthConfig{}, "", 0, noopLogger{}, false, time.Second, nil, true,
		WithStreamAuthHandler(newSubscribeLogsStreamAuthHandler()))
	require.ErrorContains(t, err, "duplicate streaming authentication handler")
}

func TestApplyDynamicPolicyUsesEveryEmbeddedBusinessScope(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		request   *servicepb.Request
		granted   internalauth.Scope
		wantCode  codes.Code
		wantScope internalauth.Scope
	}{
		{"numscript save with LedgerWrite", &servicepb.Request{Type: &servicepb.Request_SaveNumscript{SaveNumscript: &servicepb.SaveNumscriptRequest{}}}, internalauth.ScopeLedgersWrite, codes.OK, ""},
		{"numscript save with OpsWrite", &servicepb.Request{Type: &servicepb.Request_SaveNumscript{SaveNumscript: &servicepb.SaveNumscriptRequest{}}}, internalauth.ScopeOpsWrite, codes.Unauthenticated, internalauth.ScopeLedgersWrite},
		{"create index with IndexesWrite", &servicepb.Request{Type: &servicepb.Request_CreateIndex{CreateIndex: &servicepb.CreateIndexRequest{}}}, internalauth.ScopeIndexesWrite, codes.OK, ""},
		{"create index with LedgerWrite", &servicepb.Request{Type: &servicepb.Request_CreateIndex{CreateIndex: &servicepb.CreateIndexRequest{}}}, internalauth.ScopeLedgersWrite, codes.Unauthenticated, internalauth.ScopeIndexesWrite},
		{"create index with OpsWrite", &servicepb.Request{Type: &servicepb.Request_CreateIndex{CreateIndex: &servicepb.CreateIndexRequest{}}}, internalauth.ScopeOpsWrite, codes.Unauthenticated, internalauth.ScopeIndexesWrite},
		{"drop index with IndexesWrite", &servicepb.Request{Type: &servicepb.Request_DropIndex{DropIndex: &servicepb.DropIndexRequest{}}}, internalauth.ScopeIndexesWrite, codes.OK, ""},
		{"drop index with LedgerWrite", &servicepb.Request{Type: &servicepb.Request_DropIndex{DropIndex: &servicepb.DropIndexRequest{}}}, internalauth.ScopeLedgersWrite, codes.Unauthenticated, internalauth.ScopeIndexesWrite},
		{"add account type with MetadataWrite", &servicepb.Request{Type: &servicepb.Request_AddAccountType{AddAccountType: &servicepb.AddAccountTypeLedgerRequest{}}}, internalauth.ScopeMetadataWrite, codes.OK, ""},
		{"add account type with OpsWrite", &servicepb.Request{Type: &servicepb.Request_AddAccountType{AddAccountType: &servicepb.AddAccountTypeLedgerRequest{}}}, internalauth.ScopeOpsWrite, codes.Unauthenticated, internalauth.ScopeMetadataWrite},
		{"save ledger metadata with MetadataWrite", &servicepb.Request{Type: &servicepb.Request_SaveLedgerMetadata{SaveLedgerMetadata: &servicepb.SaveLedgerMetadataRequest{}}}, internalauth.ScopeMetadataWrite, codes.OK, ""},
		{"checkpoint with ClusterWrite", &servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}}, internalauth.ScopeClusterWrite, codes.OK, ""},
		{"checkpoint with OpsWrite", &servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}}, internalauth.ScopeOpsWrite, codes.Unauthenticated, internalauth.ScopeClusterWrite},
		{"delete checkpoint with OpsWrite", &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{}}}, internalauth.ScopeOpsWrite, codes.Unauthenticated, internalauth.ScopeClusterWrite},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(test.granted))
			_, err := client.Apply(context.Background(), servicepb.UnsignedApplyRequest("", test.request))
			require.Equal(t, test.wantCode, status.Code(err))
			if test.wantCode == codes.OK {
				require.EqualValues(t, 1, server.applyCalls.Load())

				return
			}
			require.Zero(t, server.applyCalls.Load())
			require.Contains(t, status.Convert(err).Message(), "requires scope "+string(test.wantScope))
		})
	}
}

func TestApplyDynamicPolicyAuthorizesEveryEmbeddedRequest(t *testing.T) {
	t.Parallel()

	server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, anonymousAuthConfig(internalauth.ScopeMetadataWrite))
	_, err := client.Apply(context.Background(), servicepb.UnsignedApplyRequest("",
		&servicepb.Request{Type: &servicepb.Request_AddAccountType{
			AddAccountType: &servicepb.AddAccountTypeLedgerRequest{},
		}},
		&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{
			CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{},
		}},
	))
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "request 1 requires scope "+string(internalauth.ScopeClusterWrite))
	require.Zero(t, server.applyCalls.Load())
}

func TestDistinctApplyScopesPreservesFirstRequestOrder(t *testing.T) {
	t.Parallel()

	requests := []*servicepb.Request{
		{Type: &servicepb.Request_AddAccountType{AddAccountType: &servicepb.AddAccountTypeLedgerRequest{}}},
		{Type: &servicepb.Request_AddAccountType{AddAccountType: &servicepb.AddAccountTypeLedgerRequest{}}},
		{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}},
	}

	require.Equal(t, []indexedScope{
		{scope: internalauth.ScopeMetadataWrite, index: 0},
		{scope: internalauth.ScopeClusterWrite, index: 2},
	}, distinctApplyScopes(requests))
}

func anonymousAuthConfig(scopes ...internalauth.Scope) internalauth.AuthConfig {
	return internalauth.AuthConfig{
		Enabled: true,
		ScopeMapping: internalauth.ScopeMapping{
			internalauth.ScopeMappingAnonymousKey: scopes,
		},
	}
}

func TestApplyDynamicAuthorizationPreservesSignedPayloadPrecedence(t *testing.T) {
	t.Parallel()

	ctx, err := internalauth.EvaluateGRPCCredentials(context.Background(), internalauth.AuthConfig{
		Enabled: true,
		ScopeMapping: internalauth.ScopeMapping{
			internalauth.ScopeMappingAnonymousKey: {internalauth.ScopeMetadataWrite},
		},
	})
	require.NoError(t, err)

	tests := []struct {
		name     string
		request  *servicepb.ApplyRequest
		wantCode codes.Code
	}{
		{
			name: "authorized request",
			request: servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_AddAccountType{},
			}),
			wantCode: codes.OK,
		},
		{
			name: "unauthorized embedded request",
			request: servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_CreateQueryCheckpoint{},
			}),
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "malformed unsigned payload",
			request:  &servicepb.ApplyRequest{},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "malformed signed payload reaches signature admission",
			request: servicepb.SignedApplyRequest(&signaturepb.SignedApplyBatch{
				Payload: []byte{0xff},
			}),
			wantCode: codes.OK,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			authorizedCtx, err := authorizeDynamicUnaryRPC(ctx, test.request, commonpb.DynamicAuthResolver_DYNAMIC_AUTH_RESOLVER_APPLY)
			require.Equal(t, test.wantCode, status.Code(err))
			if test.name == "authorized request" {
				require.Equal(t, 1, authorizedCtx.Value(applyBatchSizeKey{}))
			}
		})
	}
}

func TestMalformedSignedApplyReachesAdmissionSignatureVerification(t *testing.T) {
	t.Parallel()

	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	admission := newSignatureAdmission(t, "test-key", publicKey)
	server, client := newAuthInterceptorServer(t, ServiceAuthPolicyPublic, internalauth.AuthConfig{})
	server.applyFn = admission.Admit

	invalidSignature := servicepb.SignedApplyRequest(&signaturepb.SignedApplyBatch{
		KeyId:     "test-key",
		Payload:   []byte{0xff},
		Signature: make([]byte, ed25519.SignatureSize),
	})
	_, err = client.Apply(context.Background(), invalidSignature)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	malformedPayload := []byte{0xff}
	validSignature := servicepb.SignedApplyRequest(&signaturepb.SignedApplyBatch{
		KeyId:     "test-key",
		Payload:   malformedPayload,
		Signature: ed25519.Sign(privateKey, malformedPayload),
	})
	_, err = client.Apply(context.Background(), validSignature)
	require.Equal(t, codes.Unknown, status.Code(err), "a valid signature must reach admission payload extraction")
	require.EqualValues(t, 2, server.applyCalls.Load())
}

type allowWriteGate struct{}

func (allowWriteGate) CheckWritesAllowed() error { return nil }

func newSignatureAdmission(t *testing.T, keyID string, publicKey ed25519.PublicKey) *admissionapp.Admission {
	t.Helper()

	logger := logging.Testing()
	meterProvider := noop.NewMeterProvider()
	store, err := dal.NewStore(t.TempDir(), logger, meterProvider.Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	cache, err := cache.New(100, nil)
	require.NoError(t, err)
	attrs := attributes.New()
	keys := keystore.NewKeyStore()
	keys.AddPublicKey(keyID, publicKey, "")

	return admissionapp.NewAdmission(
		store,
		logger,
		nil,
		nil,
		plan.NewBuilder(node.NewIndexTracker(1), cache, attrs, store, nil, logger, 0),
		meterProvider,
		allowWriteGate{},
		keys,
		state.NewSharedState(),
		attrs,
		numscript.NewNumscriptCache(0),
		func(context.Context) error { return nil },
	)
}

func TestAuthenticationStateIsIndependentFromLegacyScopeContext(t *testing.T) {
	t.Parallel()

	ctx, err := internalauth.EvaluateGRPCCredentials(context.Background(), internalauth.AuthConfig{
		Enabled: true,
		ScopeMapping: internalauth.ScopeMapping{
			internalauth.ScopeMappingAnonymousKey: {internalauth.ScopeLedgersRead},
		},
	})
	require.NoError(t, err)

	delete(internalauth.ExpandedScopesFromContext(ctx), internalauth.ScopeLedgersRead)
	require.NoError(t, internalauth.AuthorizeGRPC(ctx, internalauth.ScopeLedgersRead))
}

func TestAuthScopeMapsEveryDeclaredScope(t *testing.T) {
	t.Parallel()

	mapped := map[internalauth.Scope]struct{}{}
	for number, name := range commonpb.AuthScope_name {
		scope := commonpb.AuthScope(number)
		if scope == commonpb.AuthScope_AUTH_SCOPE_UNSPECIFIED {
			continue
		}

		internal, err := authScope(scope)
		require.NoError(t, err, name)
		mapped[internal] = struct{}{}
	}

	require.Equal(t, internalauth.AllGranularScopes, mapped)
	_, err := authScope(commonpb.AuthScope(999))
	require.Equal(t, codes.Internal, status.Code(err))
}

type authInterceptorClusterServer struct {
	clusterpb.UnimplementedClusterServiceServer

	transferLeadershipCalls atomic.Int32
}

func (s *authInterceptorClusterServer) TransferLeadership(context.Context, *clusterpb.TransferLeadershipRequest) (*clusterpb.TransferLeadershipResponse, error) {
	s.transferLeadershipCalls.Add(1)

	return &clusterpb.TransferLeadershipResponse{}, nil
}

func TestAuthInterceptorLoadedEd25519Privileges(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	privateKeys := make(map[string]ed25519.PrivateKey)
	entries := make([]internalauth.Ed25519KeyEntry, 0, 2)
	for _, id := range []string{"restricted", "privileged"} {
		publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		privateKeys[id] = privateKey
		path := filepath.Join(dir, id+".hex")
		require.NoError(t, os.WriteFile(path, []byte(hex.EncodeToString(publicKey)), 0600))
		entry := internalauth.Ed25519KeyEntry{KeyID: id, PublicKeyFile: path, Scopes: []string{"ledger:read"}}
		if id == "privileged" {
			entry.Scopes = []string{"ledger:admin"}
			entry.Superuser = true
		}
		entries = append(entries, entry)
	}
	data, err := json.Marshal(internalauth.Ed25519KeysConfig{Keys: entries})
	require.NoError(t, err)
	path := filepath.Join(dir, "keys.json")
	require.NoError(t, os.WriteFile(path, data, 0600))
	loaded, err := internalauth.LoadEd25519KeySet(path)
	require.NoError(t, err)
	cfg := internalauth.AuthConfig{
		Enabled: true, KeySet: loaded.KeySet, Service: "ledger", ScopeMapping: internalauth.DefaultMapping("ledger"),
		Ed25519AllowedScopes: loaded.AllowedScopes, Ed25519SuperuserKeys: loaded.SuperuserKeys,
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server, err := NewServiceServer(ServiceAuthPolicyPublic, cfg, "", 0, noopLogger{}, false, time.Second, nil, true, WithListener(listener))
	require.NoError(t, err)
	implementation := &authInterceptorClusterServer{}
	servicepb.RegisterBucketServiceServer(server.GetServer(), &servicepb.UnimplementedBucketServiceServer{})
	clusterpb.RegisterClusterServiceServer(server.GetServer(), implementation)
	require.NoError(t, server.Listen())
	go func() {
		// Stop closes the listener; shutdown errors are covered by the cleanup below.
		_ = server.Serve()
	}()
	t.Cleanup(func() { require.NoError(t, server.Stop()) })
	conn, err := ggrpc.NewClient(listener.Addr().String(), ggrpc.WithTransportCredentials(insecure.NewCredentials()), grpcprotocol.ClientOption())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	client := clusterpb.NewClusterServiceClient(conn)

	for _, test := range []struct {
		name      string
		keyID     string
		scopes    []string
		superuser bool
		code      codes.Code
	}{
		{name: "restricted superuser", keyID: "restricted", superuser: true, code: codes.Unauthenticated},
		{name: "restricted excessive scope", keyID: "restricted", scopes: []string{"ledger:admin"}, code: codes.Unauthenticated},
		{name: "restricted valid read", keyID: "restricted", scopes: []string{"ledger:read"}, code: codes.PermissionDenied},
		{name: "privileged admin scope", keyID: "privileged", scopes: []string{"ledger:admin"}},
		{name: "privileged superuser", keyID: "privileged", superuser: true},
	} {
		// Cases share a backend counter so each RPC can prove its exact entry count.
		t.Run(test.name, func(t *testing.T) {
			claims := &oidc.AccessTokenClaims{}
			claims.Subject = test.keyID
			claims.Expiration = oidc.Time(time.Now().Add(time.Hour).Unix())
			claims.Scopes = oidc.SpaceDelimitedArray(test.scopes)
			claims.Claims = map[string]any{"superuser": test.superuser}
			payload, err := json.Marshal(claims)
			require.NoError(t, err)
			signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.EdDSA, Key: &jose.JSONWebKey{Key: privateKeys[test.keyID], KeyID: test.keyID}}, nil)
			require.NoError(t, err)
			signed, err := signer.Sign(payload)
			require.NoError(t, err)
			token, err := signed.CompactSerialize()
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
			before := implementation.transferLeadershipCalls.Load()
			_, err = client.TransferLeadership(ctx, &clusterpb.TransferLeadershipRequest{})
			require.Equal(t, test.code, status.Code(err))
			expected := before
			if test.code == codes.OK {
				expected++
			}
			require.Equal(t, expected, implementation.transferLeadershipCalls.Load(), "authorization must precede backend entry")
		})
	}
	require.EqualValues(t, 2, implementation.transferLeadershipCalls.Load())
}
