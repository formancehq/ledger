package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// Sentinel errors for admission-layer validation that does not belong to the
// domain (e.g. integration-config invariants like AWS RDS IAM auth fields).
// Domain errors stay in internal/domain; cross-cutting application errors
// live here so the domain package keeps its narrow ledger-semantics scope.
var (
	// Connection syntax errors never echo credential-bearing input or parser errors.
	ErrMirrorPostgresURLInvalid = &invalidIntegrationConfig{message: "mirrorSource.postgres.dsn must be a hierarchical URL with an explicit scheme"}
	ErrSinkNATSURLInvalid       = &invalidIntegrationConfig{message: "sink.nats.url must contain explicit nats://, tls://, ws:// or wss:// server URLs"}
	ErrSinkClickHouseURLInvalid = &invalidIntegrationConfig{message: "sink.clickhouse.dsn must be a clickhouse://, http:// or https:// URL with a host"}

	ErrMirrorSourceRequiresMirrorMode = &invalidIntegrationConfig{message: "mirrorSource requires mode MIRROR"}
	ErrMirrorModeRequiresSource       = &invalidIntegrationConfig{message: "mode MIRROR requires mirrorSource"}
	ErrSinkConfigIncomplete           = &invalidIntegrationConfig{message: "sink name and one sink type are required"}

	// ErrMirrorHTTPURLInvalid rejects unusable HTTP source URLs before the
	// configuration reaches Raft. Never include the credential-bearing input
	// or the URL parser's error in this public validation message.
	ErrMirrorHTTPURLInvalid = domain.NewValidationSentinel("MIRROR_HTTP_URL_INVALID", "mirrorSource.http.baseUrl must be a valid absolute HTTP(S) URL with a host")

	// ErrMirrorIAMRegionRequired is raised when a CreateLedger order carries a
	// Postgres mirror source with awsIamAuth set but an empty region. The
	// region is mandatory to sign the SigV4 IAM auth token, and validating it
	// at admission (rather than only at mirror-worker startup) avoids
	// persisting a malformed mirror config in the audit chain.
	ErrMirrorIAMRegionRequired = domain.NewValidationSentinel("MIRROR_IAM_REGION_REQUIRED", "mirrorSource.postgres.awsIamAuth.region is required when awsIamAuth is set")

	// ErrMirrorRewriteRuleInvalid rejects a mirror config whose rewriteRules
	// contain a rule that fails to compile: invalid CEL syntax, a match that is
	// not boolean, a cel expression that does not return a transaction, an empty
	// cel expression, or a rule set that exceeds the static caps. Rejected at
	// admission so a malformed rule fails fast before the config is persisted,
	// instead of stalling — or corrupting — the mirror on every batch.
	ErrMirrorRewriteRuleInvalid = domain.NewValidationSentinel("MIRROR_REWRITE_RULE_INVALID", "mirrorSource.rewriteRules: each rule must have a boolean match and a cel expression returning a transaction")

	// ErrMirrorAssetMappingInvalid rejects a mirror config whose assetMappings
	// cannot be compiled by v2.NewAssetMapper. Rejected at admission for the
	// same reason as rewrite rules: the mirror worker must never stall on a
	// configuration the ledger already persisted.
	ErrMirrorAssetMappingInvalid = domain.NewValidationSentinel("MIRROR_ASSET_MAPPING_INVALID", "mirrorSource.assetMappings: each entry needs a unique non-empty sourceAsset (max 64 bytes), a valid v3 asset, a color matching ^[A-Z]{0,32}$, and a unique (asset, color) target; at most 256 entries")

	// ErrLedgerNameReservedPrefix rejects the exact names "_" (system API
	// routes) and "_system" (system events) on every ledger-scoped order.
	// Other underscore-prefixed names remain valid.
	ErrLedgerNameReservedPrefix = domain.NewValidationSentinel("LEDGER_NAME_RESERVED_PREFIX", "ledger names \"_\" and \"_system\" are reserved for system use")

	// ErrIndexTargetUnsupported rejects a CreateIndex order for an IndexID the
	// builder has no backfill path for: a metadata target other than
	// ACCOUNT/TRANSACTION (e.g. LEDGER), an account builtin other than ASSET
	// (e.g. the UNSPECIFIED sentinel), a log builtin other than DATE, or an
	// out-of-range builtin enum. Such an index would be persisted in the
	// registry but never built, so it is rejected at admission (covering gRPC
	// and HTTP) rather than silently creating a permanently-unbuilt index.
	// See indexes.Supported.
	ErrIndexTargetUnsupported = domain.NewValidationSentinel("INDEX_TARGET_UNSUPPORTED", "index target not supported (metadata: ACCOUNT/TRANSACTION; account builtin: ASSET; log builtin: DATE)")

	// ErrSigningKeyInvalidLength rejects a RegisterSigningKey order whose
	// public_key is not exactly an Ed25519 public key (32 bytes). Admission
	// validates the selected algorithm before storing its length-framed row;
	// malformed client input is rejected before Raft.
	ErrSigningKeyInvalidLength = domain.NewValidationSentinel("SIGNING_KEY_INVALID_LENGTH", "signing key public_key must be exactly 32 bytes (Ed25519)")

	// An unknown algorithm must not be stored as if it were an Ed25519 key.
	ErrSigningAlgorithmUnsupported = domain.NewValidationSentinel("SIGNING_ALGORITHM_UNSUPPORTED", "signing algorithm is not supported")
)

// preloadUnavailableError stops admission when a preparation read fails.
type preloadUnavailableError struct{}

func (preloadUnavailableError) Error() string {
	return "preload unavailable: admission could not build the preload for this order; retry"
}

func (preloadUnavailableError) Kind() domain.ErrorKind { return domain.KindUnavailable }
func (preloadUnavailableError) Reason() string         { return "PRELOAD_UNAVAILABLE" }

var errPreloadUnavailable = preloadUnavailableError{}

// bucketIndexControllerIDUnsupported is rejected before proposal.
type bucketIndexControllerIDUnsupported struct{}

func (bucketIndexControllerIDUnsupported) Error() string {
	return "controller_id is only supported for ledger indexes"
}

func (bucketIndexControllerIDUnsupported) Kind() domain.ErrorKind { return domain.KindValidation }
func (bucketIndexControllerIDUnsupported) Reason() string         { return domain.ErrReasonValidation }
func (e bucketIndexControllerIDUnsupported) PublicDetails() (string, map[string]string, bool) {
	return e.Error(), nil, true
}

// mirrorAssetMappingError is ErrMirrorAssetMappingInvalid with the offending
// entry named in its message.
type mirrorAssetMappingError struct {
	cause error
}

func (e *mirrorAssetMappingError) Error() string {
	return "mirrorSource." + e.cause.Error()
}

func (e *mirrorAssetMappingError) Is(target error) bool {
	return target == ErrMirrorAssetMappingInvalid
}

func (*mirrorAssetMappingError) Kind() domain.ErrorKind { return ErrMirrorAssetMappingInvalid.Kind() }
func (*mirrorAssetMappingError) Reason() string         { return ErrMirrorAssetMappingInvalid.Reason() }
func (*mirrorAssetMappingError) FailureDetails() *commonpb.FailureDetails {
	return ErrMirrorAssetMappingInvalid.FailureDetails()
}
func (e *mirrorAssetMappingError) PublicDetails() (string, map[string]string, bool) {
	return e.Error(), nil, true
}
