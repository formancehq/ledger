package grpc

import (
	"context"

	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func newSubscribeLogsStreamAuthHandler() StreamAuthHandler {
	return StreamAuthHandler{
		FullMethod: servicepb.BucketService_SubscribeLogs_FullMethodName,
		Authorize: func(stream ggrpc.ServerStream, cfg internalauth.AuthConfig, peerOnly bool, policy *commonpb.MethodAuthPolicy) (ggrpc.ServerStream, func(), error) {
			authorized, err := authorizeStreamRPC(stream, cfg, peerOnly, policy)
			if err != nil {
				return nil, nil, err
			}
			if !cfg.Enabled || peerOnly {
				return authorized, nil, nil
			}
			claims := internalauth.ClaimsFromContext(authorized.Context())
			if claims == nil {
				return nil, nil, status.Error(codes.Unauthenticated, "SubscribeLogs requires a bearer token")
			}
			ctx, cancel := context.WithDeadline(authorized.Context(), claims.GetExpiration().Time)

			return &authServerStream{ServerStream: authorized, ctx: ctx}, cancel, nil
		},
	}
}
