package auth

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	jose "github.com/go-jose/go-jose/v4"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/formancehq/go-libs/v5/pkg/authn/oidc"
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/transport"
)

var authTracer = otel.Tracer("auth")

// AuthConfig holds the configuration for gRPC and HTTP authentication.
type AuthConfig struct {
	Enabled              bool
	KeySet               oidc.KeySet
	Issuers              []string // trusted OIDC issuers
	Service              string
	ScopeMapping         ScopeMapping
	Ed25519AllowedScopes map[string][]string // keyID -> allowed scopes (nil = no Ed25519 auth)
	Ed25519SuperuserKeys map[string]bool     // keyID -> true if the key can emit superuser-mode tokens
	ClusterSecret        string              // shared secret for peer transport authentication (empty = disabled)
}

// EvaluateGRPCCredentials validates the JWT from gRPC metadata and stores an
// immutable authentication state in the returned context.
//
// Token handling:
//   - Missing authorization metadata → no error; the request continues with the
//     "anonymous" scopes (cfg.ScopeMapping["anonymous"]). AuthorizeGRPC decides
//     whether those scopes cover a later policy requirement.
//   - Authorization metadata present but invalid → codes.Unauthenticated.
//   - Valid token → effective scopes = expansion of the token's scopes.
//
// Returns the context enriched with claims and expanded scopes. Credential
// failures return Unauthenticated; scope failures are returned by AuthorizeGRPC.
func EvaluateGRPCCredentials(ctx context.Context, cfg AuthConfig) (context.Context, error) {
	ctx, span := authTracer.Start(ctx, "auth.authenticate")
	defer span.End()

	if !cfg.Enabled {
		span.SetAttributes(attribute.Bool("auth.enabled", false))

		return withAuthenticationState(ctx, false, false, nil), nil
	}

	token, hasToken, err := BearerTokenFromGRPCContext(ctx)
	if err != nil {
		return ctx, err
	}
	if !hasToken {
		// No bearer token: fall back to anonymous scopes.
		effective := cfg.ScopeMapping.AnonymousScopes()
		ctx = WithExpandedScopes(ctx, effective)
		ctx = WithAuthPresented(ctx, false)
		ctx = transport.WithForwardedAnonymousCaller(ctx)

		return withAuthenticationState(ctx, true, false, effective), nil
	}
	// Keep the original user credential available to the service connection
	// pool. Peer transport credentials are injected separately, so forwarding
	// does not turn the cluster secret into the caller's authorization token.
	ctx = transport.WithForwardedBearerToken(ctx, token)

	keyID := extractKeyID(token)

	validated, err := validateToken(ctx, token, cfg)
	if err != nil {
		logAuthFailure(ctx, keyID, "invalid_token", err)

		return ctx, status.Errorf(codes.Unauthenticated, "invalid token: %v", err)
	}

	claims := validated.claims
	ctx = WithClaims(ctx, claims)
	ctx = WithKeyID(ctx, validated.staticKeyID)

	superuser := isSuperuserMode(claims)
	span.SetAttributes(attribute.Bool("auth.superuser_mode", superuser))

	var effective map[Scope]struct{}
	if superuser {
		effective = allScopes()
	} else {
		effective = cfg.ScopeMapping.ExpandScopes(claims.Scopes)
	}

	ctx = WithExpandedScopes(ctx, effective)
	ctx = WithAuthPresented(ctx, true)

	return withAuthenticationState(ctx, true, true, effective), nil
}

// WithPeerSystemAuthentication records an authenticated node-to-node call
// that carries no end-user token. The peer transport credential identifies a
// trusted node, while the authentication state below represents a system
// action rather than a user bearing the cluster secret.
func WithPeerSystemAuthentication(ctx context.Context) context.Context {
	ctx = WithExpandedScopes(ctx, allScopes())
	ctx = WithAuthPresented(ctx, true)
	ctx = WithClusterInternal(ctx, true)

	return withAuthenticationState(ctx, true, true, allScopes())
}

// AuthorizeGRPC checks required scopes against the immutable state produced by
// EvaluateGRPCCredentials. Missing state is an internal wiring error and fails
// closed.
func AuthorizeGRPC(ctx context.Context, scopes ...Scope) error {
	return authorizeGRPC(ctx, false, scopes...)
}

// AuthorizeGRPCAny preserves legacy grants when a resource gets a dedicated scope.
func AuthorizeGRPCAny(ctx context.Context, scopes ...Scope) error {
	return authorizeGRPC(ctx, true, scopes...)
}

func authorizeGRPC(ctx context.Context, anyScope bool, scopes ...Scope) error {
	ctx, span := authTracer.Start(ctx, "auth.authorize")
	defer span.End()

	state, ok := authenticationStateFromContext(ctx)
	if !ok {
		return status.Error(codes.Internal, "gRPC authentication state is missing")
	}
	if !state.enabled || (!anyScope && HasScope(state.scopes, scopes...)) || (anyScope && HasAnyScope(state.scopes, scopes...)) {
		return nil
	}

	if !state.presented {
		logAuthFailure(ctx, "", "missing_token", errors.New("anonymous scopes insufficient"))

		return status.Errorf(codes.Unauthenticated, "missing required scope (required: %v)", scopes)
	}

	claims := ClaimsFromContext(ctx)
	var claimedScopes []string
	if claims != nil {
		claimedScopes = claims.Scopes
	}
	logAuthFailure(ctx, KeyIDFromContext(ctx), "missing_scope", fmt.Errorf("required: %v, have: %v", scopes, claimedScopes))

	return status.Errorf(codes.PermissionDenied, "missing required scope (required: %v)", scopes)
}

// isSuperuserMode checks whether the token contains the custom "superuser": true claim,
// which grants all granular scopes regardless of what scopes the token carries.
func isSuperuserMode(claims *oidc.AccessTokenClaims) bool {
	superuser, ok := claims.Claims["superuser"]
	if !ok {
		return false
	}

	superuserBool, ok := superuser.(bool)

	return ok && superuserBool
}

// allScopes returns a set containing every granular scope.
func allScopes() map[Scope]struct{} {
	result := make(map[Scope]struct{}, len(AllGranularScopes))
	for s := range AllGranularScopes {
		result[s] = struct{}{}
	}

	return result
}

// bearerTokenFromContext extracts the Bearer token from gRPC incoming metadata.
// The boolean return is false when the metadata is absent or carries no
// Bearer-prefixed authorization value — those cases are treated as "no token
// presented" rather than "invalid token".
func BearerTokenFromGRPCContext(ctx context.Context) (string, bool, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false, nil
	}

	values := md.Get("authorization")
	if len(values) == 0 {
		return "", false, nil
	}
	if len(values) != 1 {
		return "", false, status.Error(codes.Unauthenticated, "ambiguous authorization metadata")
	}

	authHeader := values[0]
	if !strings.HasPrefix(strings.ToLower(authHeader), "bearer ") {
		return "", false, nil
	}

	return strings.TrimSpace(authHeader[7:]), true, nil
}

type validatedToken struct {
	claims      *oidc.AccessTokenClaims
	staticKeyID string
}

// validateToken validates a JWT token. It supports both OIDC (RS256/ES256/PS256) and
// EdDSA tokens. For EdDSA tokens, the issuer check is skipped (self-signed) and
// key-level scope enforcement is applied when Ed25519AllowedScopes is configured.
// Only the validated static credential path supplies an attribution key ID;
// an OIDC kid identifies a verification key, not the caller's credential source.
func validateToken(ctx context.Context, token string, cfg AuthConfig) (*validatedToken, error) {
	claims := &oidc.AccessTokenClaims{}

	decrypted, err := oidc.DecryptToken(token)
	if err != nil {
		return nil, err
	}

	payload, err := oidc.ParseToken(decrypted, claims)
	if err != nil {
		return nil, err
	}

	// Accept EdDSA in addition to the default algorithms (RS256, ES256, PS256).
	supportedAlgs := []string{
		string(jose.RS256), string(jose.ES256), string(jose.PS256),
		string(jose.EdDSA),
	}

	sigAlg, err := oidc.CheckSignature(ctx, decrypted, payload, supportedAlgs, cfg.KeySet)
	if err != nil {
		return nil, err
	}

	var staticKeyID string
	if sigAlg == jose.EdDSA {
		staticKeyID = extractKeyID(decrypted)
		// EdDSA tokens are self-signed: skip OIDC issuer check.
		// Enforce key-level scope restrictions if configured.
		if cfg.Ed25519AllowedScopes != nil {
			err := enforceAllowedScopes(claims.Scopes, staticKeyID, cfg.Ed25519AllowedScopes, cfg.Ed25519SuperuserKeys, cfg.ScopeMapping)
			if err != nil {
				return nil, err
			}

			// If the token claims superuser mode, verify the signing key is allowed.
			if isSuperuserMode(claims) {
				if err := enforceSuperuserClaim(staticKeyID, cfg.Ed25519SuperuserKeys); err != nil {
					return nil, err
				}
			}
		}
	} else if !slices.Contains(cfg.Issuers, claims.Issuer) {
		return nil, fmt.Errorf("%w: got: %s, trusted: %v", oidc.ErrIssuerInvalid, claims.Issuer, cfg.Issuers)
	}

	if err := oidc.CheckExpiration(claims, 0); err != nil {
		return nil, err
	}

	return &validatedToken{claims: claims, staticKeyID: staticKeyID}, nil
}

// extractKeyID extracts the kid from a compact JWS token header.
func extractKeyID(token string) string {
	jws, err := jose.ParseSigned(token, []jose.SignatureAlgorithm{jose.EdDSA, jose.RS256, jose.ES256, jose.PS256})
	if err != nil || len(jws.Signatures) == 0 {
		return ""
	}

	return jws.Signatures[0].Header.KeyID
}

// logAuthFailure logs an authentication or authorization failure with structured fields
// and records it on the current OpenTelemetry span. Setting the span status to Error
// lets the collector identify authentication failures when applying tail-sampling
// policies to the exported spans.
func logAuthFailure(ctx context.Context, keyID, reason string, err error) {
	fields := map[string]any{
		"reason": reason,
		"error":  err.Error(),
	}
	if keyID != "" {
		fields["keyId"] = keyID
	}

	var remoteAddr string
	if p, ok := peer.FromContext(ctx); ok {
		remoteAddr = p.Addr.String()
		fields["remoteAddr"] = remoteAddr
	}

	logging.FromContext(ctx).WithFields(fields).Infof("auth failure")

	// Preserve error status and exception details for collector-side sampling.
	span := trace.SpanFromContext(ctx)

	attrs := []attribute.KeyValue{
		attribute.String("auth.failure.reason", reason),
		attribute.String("auth.failure.error", err.Error()),
	}
	if keyID != "" {
		attrs = append(attrs, attribute.String("auth.key_id", keyID))
	}

	if remoteAddr != "" {
		attrs = append(attrs, attribute.String("auth.remote_addr", remoteAddr))
	}

	span.SetAttributes(attrs...)
	span.RecordError(err)
	span.SetStatus(otelcodes.Error, "auth failure: "+reason)
}
