package bootstrap

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/pebblecfg"
)

// AuthFlagConfig captures the authentication flag values without runtime objects.
type AuthFlagConfig struct {
	Enabled          bool
	Issuer           string
	Issuers          []string
	Service          string
	Ed25519KeysFile  string
	ScopeMappingFile string // path to JSON file mapping virtual scopes to granular scopes
	ScopeMappingJSON string // raw JSON string mapping (used by operator, env var AUTH_SCOPE_MAPPING)
	// AnonymousScopes is a CSV of granular scopes (or "*:read" / "*:write"
	// wildcards) granted to requests that arrive without a bearer token.
	// Use "*:read" to enable the "writes-only" auth mode: reads are public,
	// writes require a valid token. Empty (default) preserves the historical
	// strict behavior where every request must authenticate.
	AnonymousScopes string
	// OIDCDiscoveryTimeout bounds OIDC discovery (via a context deadline) and the
	// keyset's JWKS fetches (via the HTTP client timeout) under one
	// operator-controlled ceiling. 0 leaves them unbounded; the default (set in
	// cmd/server/server.go) is 10s.
	OIDCDiscoveryTimeout time.Duration
}

// TrustedIssuers returns the singular Issuer followed by Issuers, without
// duplicates.
func (a AuthFlagConfig) TrustedIssuers() []string {
	issuers := make([]string, 0, len(a.Issuers)+1)
	for _, issuer := range append([]string{a.Issuer}, a.Issuers...) {
		if issuer != "" && !slices.Contains(issuers, issuer) {
			issuers = append(issuers, issuer)
		}
	}

	return issuers
}

// TLSMode controls the TLS posture of gRPC servers and the inter-node dialer.
//
//   - disabled: plaintext only.
//   - optional: server accepts both TLS and plaintext (cmux dual-listener);
//     client probes TLS first then falls back to plaintext per-peer. Used as
//     a transitional state by the operator during a TLS toggle so that pods
//     mid-rolling-update can still talk to peers on the other side of the
//     transition.
//   - required: TLS only (strict).
type TLSMode string

const (
	TLSModeDisabled TLSMode = "disabled"
	TLSModeOptional TLSMode = "optional"
	TLSModeRequired TLSMode = "required"
)

// Valid reports whether m is one of the recognized TLS modes.
func (m TLSMode) Valid() bool {
	switch m {
	case TLSModeDisabled, TLSModeOptional, TLSModeRequired:
		return true
	}

	return false
}

// AllowsTLS reports whether the mode permits TLS connections (server side)
// or attempts them (client side).
func (m TLSMode) AllowsTLS() bool {
	return m == TLSModeOptional || m == TLSModeRequired
}

// AllowsPlaintext reports whether the mode permits plaintext connections.
func (m TLSMode) AllowsPlaintext() bool {
	return m == TLSModeDisabled || m == TLSModeOptional
}

type TLSConfig struct {
	Mode     TLSMode
	CertFile string
	KeyFile  string
	CAFile   string
	// RequireClientCert switches inbound mTLS from VerifyClientCertIfGiven
	// (the default — a missing client cert is accepted, authentication then
	// relies on cluster-secret / JWT) to RequireAndVerifyClientCert, where a
	// peer that fails to present a CA-signed certificate is rejected at the
	// TLS layer before any application code runs. Only honored when CAFile
	// is set — required by config validation.
	RequireClientCert bool
}

type HealthConfig struct {
	Interval            time.Duration
	WALThreshold        float64
	DataThreshold       float64
	WALResumeThreshold  float64
	DataResumeThreshold float64
	ClockSkewThreshold  time.Duration
}

// ReadIndexConfig holds configuration for the Pebble read index store.
type ReadIndexConfig struct {
	Dir          string           // empty = default (<data-dir>/read-indexes/)
	BatchSize    int              // log entries per Pebble batch commit (0 = default 1000)
	PebbleConfig pebblecfg.Config // Pebble tunables for the read index
}

// AuditIndexConfig holds configuration for the audit secondary index worker.
type AuditIndexConfig struct {
	BatchSize int // audit entries per Pebble batch (0 = default 1000)
}

// SnapshotSyncConfig holds configuration for the session-based snapshot sync protocol.
type SnapshotSyncConfig struct {
	SessionTTL     time.Duration // Server-side session lifetime before reaper cleanup
	Parallelism    int           // Number of parallel file fetch workers on the client
	RetryCount     int           // Session-level retry attempts on transient errors
	FileRetryCount int           // Per-file retry attempts on transient stream errors
}

// Validate enforces that snapshot sync flags name workable values. The
// snapshot fetcher uses retryCount as `for attempt := range f.retryCount`
// (zero means no attempts → the node never catches up), and parallelism is
// passed to errgroup.SetLimit where 0 means "serial" and negative means
// "unlimited"; both extremes are operational failure modes.
func (c SnapshotSyncConfig) Validate() error {
	if c.Parallelism < 1 || c.Parallelism > 1024 {
		return fmt.Errorf("--snapshot-parallelism must be in [1, 1024] (got %d)", c.Parallelism)
	}

	if c.RetryCount < 1 || c.RetryCount > 100 {
		return fmt.Errorf("--snapshot-retry-count must be in [1, 100] (got %d)", c.RetryCount)
	}

	if c.FileRetryCount < 1 || c.FileRetryCount > 100 {
		return fmt.Errorf("--snapshot-file-retry-count must be in [1, 100] (got %d)", c.FileRetryCount)
	}

	if c.SessionTTL <= 0 {
		return fmt.Errorf("--snapshot-session-ttl must be > 0 (got %s)", c.SessionTTL)
	}

	return nil
}

type Config struct {
	RaftConfig             node.NodeConfig
	Debug                  bool
	HTTPPort               int
	GRPCPort               int
	GRPCPeerPort           int
	TransportConfig        node.TransportConfig
	DataDir                string
	PebbleConfig           dal.Config
	HealthConfig           HealthConfig
	ClusterID              string
	AdmissionMetrics       bool
	ResponseSigningKeyFile string
	PoolConfig             transport.PoolConfig
	TLSConfig              TLSConfig
	AuthConfig             AuthFlagConfig
	ClusterSecret          string
	BackupCredentialsKey   string
	Restore                bool
	// RestoreListen is the bind host for restore-mode servers (gRPC + HTTP).
	// Defaults (via EffectiveRestoreListen) to "127.0.0.1" so the destructive
	// restore RPCs are not exposed on the public network unless the operator
	// opts in. Set to "0.0.0.0" or a specific external interface to allow
	// remote calls (requires TLS + upstream firewalling — restore RPCs are
	// not authenticated today).
	RestoreListen string
	// RestoreDownloadParallelism caps the number of concurrent S3 file downloads
	// during an async restore. 0 means use the default (16). The server clamps
	// the effective value to [1, 64].
	RestoreDownloadParallelism int
	// SpoolSegmentMaxBytes caps the size of a spool segment before rotation
	// (sealing). 0 means use the spool default (256Mi).
	SpoolSegmentMaxBytes int64
	NumscriptCacheSize   int
	MirrorMaxBatchSize   int
	// MaxExecutionPlanSize caps the number of AttributeCoverage entries an
	// ExecutionPlan may carry. 0 disables the cap. See plan.Builder.
	MaxExecutionPlanSize        int
	UnsafeSkipConfigValidation  bool
	SentinelMode                bool
	ReadIndexConfig             ReadIndexConfig
	AuditIndexConfig            AuditIndexConfig
	QueryProfileThreshold       time.Duration
	GRPCSlowThreshold           time.Duration
	BloomConfig                 *commonpb.ClusterConfig
	IdempotencyTTL              time.Duration
	IdempotencyEvictionInterval time.Duration
	// ExperimentalStoreCheck enables on-demand integrity checks through the local gRPC service.
	ExperimentalStoreCheck bool
	// ClusterPolicyRevision is the desired revision of the replicated cluster
	// policy. The leader-side reconciler proposes the policy when it exceeds the
	// applied revision. Node-local for now; PR4 derives it from the operator
	// resource generation.
	ClusterPolicyRevision uint64
	// QueryCheckpointLimit is the desired cap on live query checkpoints, carried
	// in the replicated cluster policy.
	QueryCheckpointLimit uint64
	BackupHistoryLimit   uint64
	// Metadata size ceilings, carried in the replicated cluster policy. They are
	// the configurable form of domain.MetadataLimits: admission enforces them on
	// every public entry path and FSM apply enforces them on the metadata a
	// Numscript program merges in. Node-local here only to shape the policy the
	// leader proposes — apply never reads these fields (invariant #2).
	//
	// Each is scoped to a single command. Changing one requires bumping
	// ClusterPolicyRevision, like any other policy field.
	MetadataMaxEntriesPerEntity uint64
	MetadataMaxKeyBytes         uint64
	MetadataMaxValueBytes       uint64
	MetadataMaxEntityBytes      uint64
	MetadataMaxCommandBytes     uint64
	KVMaxKeyBytes               uint64
	KVMaxValueBytes             uint64
	SnapshotSyncConfig          SnapshotSyncConfig
}

// MetadataLimits is the metadata size contract this node would propose in the
// cluster policy. It is the desired configuration, not the effective one: the
// effective ceilings are whatever the committed policy carries.
func (c Config) MetadataLimits() domain.MetadataLimits {
	return domain.MetadataLimits{
		MaxEntriesPerEntity:     c.MetadataMaxEntriesPerEntity,
		MaxKeyBytes:             c.MetadataMaxKeyBytes,
		MaxValueBytes:           c.MetadataMaxValueBytes,
		MaxTotalBytesPerEntity:  c.MetadataMaxEntityBytes,
		MaxTotalBytesPerCommand: c.MetadataMaxCommandBytes,
	}
}

// EffectiveRestoreListen returns the bind host for restore mode, falling
// back to 127.0.0.1 when the flag is unset. Used by both the gRPC and HTTP
// restore listeners so the two stay in sync.
func (c Config) EffectiveRestoreListen() string {
	if c.RestoreListen == "" {
		return "127.0.0.1"
	}

	return c.RestoreListen
}

// RedactedSecretPlaceholder replaces inline secret values when the config is
// rendered (e.g. printed at startup), so cluster secrets and signing keys never
// leak into terminals, CI logs, or support bundles.
const RedactedSecretPlaceholder = "***REDACTED***"

// redactedCopy returns a copy of the config with inline secrets blanked, as a
// type that carries no Marshal methods — so json/yaml render it as plain fields
// without recursing back into MarshalJSON/MarshalYAML. A non-empty secret
// becomes the placeholder; an empty one is left empty to preserve "is it
// configured?" visibility. New secret fields must be added here (single source
// of truth) so both encoders stay redacted.
func (c Config) redactedCopy() configAlias {
	redacted := configAlias(c)

	if redacted.ClusterSecret != "" {
		redacted.ClusterSecret = RedactedSecretPlaceholder
	}
	if redacted.BackupCredentialsKey != "" {
		redacted.BackupCredentialsKey = RedactedSecretPlaceholder
	}

	// PoolConfig.AuthToken carries the inter-node bearer token (set to the
	// cluster secret); redact it too even though it is populated after startup.
	if redacted.PoolConfig.AuthToken != "" {
		redacted.PoolConfig.AuthToken = RedactedSecretPlaceholder
	}

	return redacted
}

// configAlias has Config's fields but none of its methods, breaking the
// marshal recursion in redactedCopy.
type configAlias Config

// MarshalYAML redacts inline secret fields before the config is serialized.
// Config is only marshaled for display, so redacting at the type level
// guarantees secrets are never rendered regardless of the call site or format.
func (c Config) MarshalYAML() (any, error) {
	return c.redactedCopy(), nil
}

// MarshalJSON mirrors MarshalYAML so JSON output (e.g. a future --output json)
// is redacted too — encoding/json does not honor MarshalYAML.
func (c Config) MarshalJSON() ([]byte, error) {
	return json.Marshal(c.redactedCopy())
}

func (c Config) Validate() error {
	if c.ClusterID == "" {
		return errors.New("--cluster-id is required")
	}
	if c.BackupCredentialsKey != "" {
		key, err := hex.DecodeString(c.BackupCredentialsKey)
		if err != nil || len(key) != 32 {
			return errors.New("--backup-credentials-key must be 64 hexadecimal characters (32 bytes)")
		}
	}
	if err := c.validatePeerGRPCPort(); err != nil {
		return err
	}

	if err := c.validateTLSConfig(); err != nil {
		return err
	}

	// Reject cluster-secret without TLS — the secret would be sent in plaintext.
	if c.ClusterSecret != "" && c.TLSConfig.Mode == TLSModeDisabled {
		return errors.New("--cluster-secret requires TLS (set --tls-mode to optional or required and provide --tls-cert-file / --tls-key-file); the secret would be sent in plaintext otherwise")
	}

	if err := c.validateAuthConfig(); err != nil {
		return err
	}

	if err := c.RaftConfig.Validate(); err != nil {
		return err
	}

	if err := c.TransportConfig.Validate(); err != nil {
		return err
	}

	if err := c.SnapshotSyncConfig.Validate(); err != nil {
		return err
	}

	if err := c.validateBloomConfig(); err != nil {
		return err
	}

	// The reconciler only proposes when the desired revision exceeds the applied
	// one, and the FSM reserves revision 0 for "no policy committed"; a zero
	// desired revision would never commit a policy, leaving the node write-unready.
	if c.ClusterPolicyRevision == 0 {
		return errors.New("--cluster-policy-revision must be greater than zero")
	}

	if c.QueryCheckpointLimit == 0 {
		return errors.New("--query-checkpoint-limit must be greater than zero")
	}
	if c.BackupHistoryLimit == 0 {
		return errors.New("--backup-history-limit must be greater than zero")
	}

	if err := c.validateMetadataLimits(); err != nil {
		return err
	}
	if c.KVMaxKeyBytes == 0 || c.KVMaxValueBytes == 0 {
		return errors.New("--kv-max-key-bytes and --kv-max-value-bytes must be greater than zero")
	}
	if c.KVMaxKeyBytes > domain.MaxKVKeyBytes || c.KVMaxValueBytes > domain.MaxKVValueBytes {
		return errors.New("KV limits exceed the transport safety bounds")
	}

	// A negative TTL wraps to a huge value once converted to the policy's
	// unsigned micros, so reject it at boot rather than committing a garbage
	// idempotency window.
	if c.IdempotencyTTL < 0 {
		return errors.New("--idempotency-ttl must not be negative")
	}

	// The policy stores whole microseconds, and 0 means never expire: a
	// positive sub-microsecond TTL would truncate to that sentinel.
	if c.IdempotencyTTL > 0 && c.IdempotencyTTL < time.Microsecond {
		return errors.New("--idempotency-ttl must be 0 or at least 1µs")
	}

	// The health worker requires a positive ticker interval; zero does not
	// disable polling. Reject invalid input before starting its goroutine.
	if c.HealthConfig.Interval <= 0 {
		return errors.New("--health-check-interval must be greater than zero")
	}

	if err := validateHealthThresholds(c.HealthConfig.WALThreshold, c.HealthConfig.WALResumeThreshold); err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	if err := validateHealthThresholds(c.HealthConfig.DataThreshold, c.HealthConfig.DataResumeThreshold); err != nil {
		return fmt.Errorf("data: %w", err)
	}

	return nil
}

func (c Config) validatePeerGRPCPort() error {
	peerPort := c.PeerGRPCPort()
	if peerPort < 1 || peerPort > 65535 {
		return fmt.Errorf("--grpc-peer-port must resolve to a port between 1 and 65535, got %d", peerPort)
	}
	if peerPort == c.GRPCPort {
		return fmt.Errorf("--grpc-peer-port must differ from --grpc-port, both are %d", peerPort)
	}
	if peerPort == c.HTTPPort {
		return fmt.Errorf("--grpc-peer-port must differ from --http-port, both are %d", peerPort)
	}
	if _, raftPort, err := net.SplitHostPort(c.RaftConfig.BindAddr); err == nil && raftPort == strconv.Itoa(peerPort) {
		return fmt.Errorf("--grpc-peer-port must differ from the Raft bind port, both are %d", peerPort)
	}

	return nil
}

// validateBloomConfig rejects invalid enabled-filter rates before Fx constructs
// the filter set. CLI zero rates have already been normalized to the default;
// expectedKeys=0 disables a filter and its rate is unused.
func (c Config) validateBloomConfig() error {
	filters := []struct {
		name   string
		config *commonpb.BloomTypeConfig
	}{
		{"volumes", c.BloomConfig.GetBloomVolumes()},
		{"metadata", c.BloomConfig.GetBloomMetadata()},
		{"references", c.BloomConfig.GetBloomReferences()},
		{"ledgers", c.BloomConfig.GetBloomLedgers()},
		{"boundaries", c.BloomConfig.GetBloomBoundaries()},
		{"transactions", c.BloomConfig.GetBloomTransactions()},
		{"sink-configs", c.BloomConfig.GetBloomSinkConfigs()},
		{"numscript-versions", c.BloomConfig.GetBloomNumscriptVersions()},
		{"numscript-contents", c.BloomConfig.GetBloomNumscriptContents()},
		{"ledger-metadata", c.BloomConfig.GetBloomLedgerMetadata()},
		{"prepared-queries", c.BloomConfig.GetBloomPreparedQueries()},
		{"indexes", c.BloomConfig.GetBloomIndexes()},
	}
	for _, filter := range filters {
		if filter.config.GetExpectedKeys() == 0 {
			continue
		}
		rate := filter.config.GetFpRate()
		// The positive conjunction also rejects NaN; infinities fail a bound.
		if !(rate > 0 && rate < 1) {
			return fmt.Errorf("--bloom-%s-fp-rate must be finite and in (0,1), got %v", filter.name, rate)
		}
	}

	return nil
}

// validateMetadataLimits rejects metadata ceilings that cannot be committed as
// a cluster policy. Zero is refused rather than treated as "unlimited": a
// mistyped flag must fail the boot, not silently remove the bound that keeps a
// single write from replicating an unbounded payload through Raft. The ordering
// rules are refused too, because the wider of two contradictory ceilings is
// unreachable — an operator raising it would observe no effect.
//
// The FSM re-checks the same rules when the policy is proposed, so a hand-built
// policy cannot bypass this; validating here turns the mistake into a boot
// failure with the offending flag named.
func (c Config) validateMetadataLimits() error {
	if err := c.MetadataLimits().Validate(); err != nil {
		return fmt.Errorf("invalid metadata flags (--metadata-max-entries, --metadata-max-key-bytes, "+
			"--metadata-max-value-bytes, --metadata-max-entity-bytes, --metadata-max-command-bytes): %w", err)
	}

	return nil
}

// validateTLSConfig enforces TLS configuration invariants.
func (c Config) validateTLSConfig() error {
	if !c.TLSConfig.Mode.Valid() {
		return fmt.Errorf("--tls-mode must be one of %q, %q, %q (got %q)",
			TLSModeDisabled, TLSModeOptional, TLSModeRequired, c.TLSConfig.Mode)
	}

	if c.TLSConfig.Mode == TLSModeDisabled {
		return nil
	}

	if c.TLSConfig.CertFile == "" || c.TLSConfig.KeyFile == "" {
		return fmt.Errorf("--tls-mode=%s requires --tls-cert-file and --tls-key-file", c.TLSConfig.Mode)
	}

	if c.TLSConfig.RequireClientCert && c.TLSConfig.CAFile == "" {
		return errors.New("--tls-require-client-cert requires --tls-ca-file (cannot verify peer certs without a CA)")
	}

	return nil
}

// validateAuthConfig enforces authentication configuration invariants.
// It prevents unsafe combinations where credentials are configured but
// authentication is disabled, or where authentication is enabled without
// an OIDC issuer or Ed25519 keys.
func (c Config) validateAuthConfig() error {
	auth := c.AuthConfig

	if auth.Enabled {
		if len(auth.TrustedIssuers()) == 0 && auth.Ed25519KeysFile == "" {
			return errors.New("--auth-enabled requires either --auth-issuer / --auth-issuers (OIDC) or --auth-ed25519-keys (Ed25519)")
		}

		// Reject auth without full TLS — bearer JWT/Ed25519 tokens would be
		// exposed to plaintext interception otherwise. Unlike the --cluster-secret
		// guard in Validate() (which permits `optional` because the operator drives
		// zero-downtime inter-node TLS migration through that transitional
		// dual-listener), the external service API demands `required`: `optional`
		// still accepts plaintext client connections, so a client could send
		// Authorization metadata in cleartext.
		if c.TLSConfig.Mode != TLSModeRequired {
			return errors.New("--auth-enabled requires --tls-mode=required (with --tls-cert-file / --tls-key-file); bearer tokens would otherwise be exposed to plaintext interception (--tls-mode=optional still accepts plaintext connections)")
		}

		if c.ClusterSecret == "" {
			return errors.New("--auth-enabled requires --cluster-secret; peer forwarding requires the cluster secret")
		}

		return nil
	}

	// Auth is disabled — warn about credentials that will be ignored.
	var unused []string
	if auth.Issuer != "" {
		unused = append(unused, "--auth-issuer")
	}

	if auth.Ed25519KeysFile != "" {
		unused = append(unused, "--auth-ed25519-keys")
	}

	if auth.ScopeMappingFile != "" {
		unused = append(unused, "--auth-scope-mapping-file")
	}

	if auth.ScopeMappingJSON != "" {
		unused = append(unused, "AUTH_SCOPE_MAPPING")
	}

	if len(unused) > 0 {
		return fmt.Errorf("authentication is disabled but the following flags are set: %v; either enable auth with --auth-enabled or remove these flags", unused)
	}

	return nil
}

// ServiceAdvertiseAddr returns the routable gRPC service address for this node.
// It derives the host from the Raft advertise address and uses the gRPC port,
// preserving IPv6 brackets so other nodes can reach this node's service API.
func (c Config) ServiceAdvertiseAddr() string {
	host, _, err := net.SplitHostPort(c.RaftConfig.AdvertiseAddr)
	if err != nil {
		host = c.RaftConfig.AdvertiseAddr
	}

	return net.JoinHostPort(host, strconv.Itoa(c.GRPCPort))
}

// PeerGRPCPort is the dedicated service port used for authenticated
// inter-node forwarding. A zero value keeps programmatic configurations
// backwards-compatible by placing it immediately after the public service
// port. When the public port is 0 (an ephemeral listener used by local tests),
// retain the standard 8889 peer port instead of trying to bind port 1.
func (c Config) PeerGRPCPort() int {
	if c.GRPCPeerPort != 0 {
		return c.GRPCPeerPort
	}
	if c.GRPCPort == 0 {
		return 8889
	}

	return c.GRPCPort + 1
}

// PeerServiceAdvertiseAddr returns the address other Ledger nodes use for
// authenticated service forwarding. The public service address remains
// available through ServiceAdvertiseAddr.
func (c Config) PeerServiceAdvertiseAddr() string {
	host, _, err := net.SplitHostPort(c.RaftConfig.AdvertiseAddr)
	if err != nil {
		host = c.RaftConfig.AdvertiseAddr
	}

	return net.JoinHostPort(host, strconv.Itoa(c.PeerGRPCPort()))
}
