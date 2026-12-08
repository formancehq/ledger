package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// These admission-only errors cover mirror configuration checks performed by
// custom validators. Annotated protobuf rules return generated errors instead.
var (
	ErrMirrorSourceRequiresMirrorMode = &invalidIntegrationConfig{message: "mirrorSource requires mode MIRROR"}
	ErrMirrorModeRequiresSource       = &invalidIntegrationConfig{message: "mode MIRROR requires mirrorSource"}
	// Mirror ingestion cannot keep a matching account at zero, so a TRANSIENT
	// type would reject later ingest batches that leave one non-zero.
	ErrMirrorTransientAccountType = &invalidIntegrationConfig{message: "mode MIRROR does not accept a TRANSIENT account type"}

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


	// An unknown algorithm must not be stored as if it were an Ed25519 key.
	ErrSigningAlgorithmUnsupported = domain.NewValidationSentinel("SIGNING_ALGORITHM_UNSUPPORTED", "signing algorithm is not supported")
)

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

func (*mirrorAssetMappingError) Kind() ledgerproto.ErrorKind {
	return ErrMirrorAssetMappingInvalid.Kind()
}
func (*mirrorAssetMappingError) Reason() string { return ErrMirrorAssetMappingInvalid.Reason() }
func (*mirrorAssetMappingError) FailureDetails() *commonpb.FailureDetails {
	return ErrMirrorAssetMappingInvalid.FailureDetails()
}
func (e *mirrorAssetMappingError) PublicDetails() (string, map[string]string, bool) {
	return e.Error(), nil, true
}
