package testserver

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"
)

// TestNodeConfig holds the common configuration for a test node.
type TestNodeConfig struct {
	NodeID    int
	ClusterID string
	// Ports must come from a NodeLease. It replaces the former
	// HTTPPort/RaftPort/GRPCPort int fields so a hand-picked port cannot be
	// passed here at all (EN-1784).
	Ports        NodePorts
	WalDir       string
	DataDir      string
	Debug        bool
	Output       io.Writer
	TickInterval time.Duration
}

// DefaultTestInstruments returns the standard set of test instruments for a node.
// Callers append extra instruments (e.g. WithBootstrap, TLS, auth) to the returned slice.
func DefaultTestInstruments(cfg TestNodeConfig) []testservice.Instrumentation {
	if !cfg.Ports.Allocated() {
		panic("testserver: TestNodeConfig.Ports must come from testserver.AllocateNodeLease().Ports(); " +
			"hand-picked ports are what caused EN-1784")
	}

	if cfg.TickInterval == 0 {
		cfg.TickInterval = 10 * time.Millisecond
	}

	return []testservice.Instrumentation{
		testservice.DebugInstrumentation(cfg.Debug),
		testservice.OutputInstrumentation(cfg.Output),
		WithNodeID(cfg.NodeID),
		WithClusterID(cfg.ClusterID),
		WithHTTPPort(cfg.Ports.HTTP()),
		WithWalDir(cfg.WalDir),
		WithDataDir(cfg.DataDir),
		WithRaftPort(cfg.Ports.Raft()),
		WithGRPCPort(cfg.Ports.GRPC()),
		WithGRPCPeerPort(cfg.Ports.Peer()),
		WithMaintenanceInterval(5 * time.Second),
		WithDebug(cfg.Debug),
		WithRaftTickInterval(cfg.TickInterval),
		WithRaftHeartbeatTick(1),
		WithRaftElectionTick(10),
		// E2E nodes share the developer or CI host filesystem. Keep the
		// production disk-pressure gate from making unrelated tests depend on
		// that host's current occupancy; dedicated health tests exercise the
		// gate with explicit thresholds.
		withHealthDiskThresholds(1, 0.99),
		WithBloomTestConfig(),
	}
}

// Option functions

func WithHTTPPort(port int) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--http-port", strconv.Itoa(port))

		return nil
	}
}

func WithGRPCPort(port int) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--grpc-port", strconv.Itoa(port))

		return nil
	}
}

func WithGRPCPeerPort(port int) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--grpc-peer-port", strconv.Itoa(port))

		return nil
	}
}

func WithRaftPort(port int) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--bind-addr", fmt.Sprintf(":%d", port))

		return nil
	}
}

func WithRaftAdvertiseAddr(address string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--advertise-addr", address)

		return nil
	}
}

func WithWalDir(dir string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--wal-dir", dir)

		return nil
	}
}

func WithDataDir(dir string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--data-dir", dir)

		return nil
	}
}

func WithNodeID(nodeID int) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--node-id", strconv.Itoa(nodeID))

		return nil
	}
}

func WithBootstrap() testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--bootstrap")

		return nil
	}
}

func WithClusterPolicyRevision(revision uint64) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--cluster-policy-revision", strconv.FormatUint(revision, 10))

		return nil
	}
}

func WithMirrorPromotionCatchUpActivation() testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--activate-mirror-promotion-catch-up")

		return nil
	}
}

func WithQueryCheckpointLimit(limit uint64) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--query-checkpoint-limit", strconv.FormatUint(limit, 10))

		return nil
	}
}

func WithAutoPromoteThreshold(threshold uint64) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--learner-promotion-threshold", strconv.FormatUint(threshold, 10))

		return nil
	}
}

func WithMaintenanceInterval(interval time.Duration) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--maintenance-interval", interval.String())

		return nil
	}
}

// withHealthDiskThresholds configures the WAL and data disk-pressure block and
// resume marks shared by the default test nodes.
func withHealthDiskThresholds(block, resume float64) testservice.InstrumentationFunc {
	return func(_ context.Context, cfg *testservice.RunConfiguration) error {
		blockArg := strconv.FormatFloat(block, 'f', -1, 64)
		resumeArg := strconv.FormatFloat(resume, 'f', -1, 64)
		cfg.AppendArgs(
			"--health-wal-threshold", blockArg,
			"--health-data-threshold", blockArg,
			"--health-wal-resume-threshold", resumeArg,
			"--health-data-resume-threshold", resumeArg,
		)

		return nil
	}
}

func WithRaftElectionTick(tick int) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--raft-election-tick", strconv.Itoa(tick))

		return nil
	}
}

func WithRaftHeartbeatTick(tick int) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--raft-heartbeat-tick", strconv.Itoa(tick))

		return nil
	}
}

func WithRaftTickInterval(interval time.Duration) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--raft-tick-interval", interval.String())

		return nil
	}
}

func WithRaftCompactionMargin(margin uint64) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--raft-compaction-margin", strconv.FormatUint(margin, 10))

		return nil
	}
}

func WithClusterID(id string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--cluster-id", id)

		return nil
	}
}

func WithDebug(v bool) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		if v {
			cfg.AppendArgs("--debug")
		}

		return nil
	}
}

// WithJoin sets --join to the Raft transport address of an existing
// cluster member. The joining node calls ClusterBootstrapService on the
// RaftServer (not the external service gRPC port).
func WithJoin(raftAddr string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--join", raftAddr)

		return nil
	}
}

// WithTLSMode sets --tls-mode (disabled, optional, or required). When
// combined with WithTLSCertFile/WithTLSKeyFile the server activates TLS.
func WithTLSMode(mode string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--tls-mode", mode)

		return nil
	}
}

func WithTLSCertFile(path string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--tls-cert-file", path)

		return nil
	}
}

func WithTLSKeyFile(path string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--tls-key-file", path)

		return nil
	}
}

func WithTLSCACertFile(path string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--tls-ca-cert-file", path)

		return nil
	}
}

func WithRestore() testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--restore")

		return nil
	}
}

// WithClusterSecret sets --cluster-secret, the shared bearer token that the
// inter-node RaftServer (including the ClusterBootstrapService used by
// --join) requires on every RPC. --cluster-secret requires TLS, so this is
// normally combined with WithTLSMode + cert/key instruments.
func WithClusterSecret(secret string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--cluster-secret", secret)

		return nil
	}
}

// WithBackupCredentialsKey sets the shared key used to seal explicit backup credentials.
func WithBackupCredentialsKey(key string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--backup-credentials-key", key)

		return nil
	}
}

func WithResponseSigningKey(path string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--response-signing-key", path)

		return nil
	}
}

func WithAuthEnabled() testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--auth-enabled")

		return nil
	}
}

func WithAuthIssuer(issuer string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--auth-issuer", issuer)

		return nil
	}
}

func WithAuthIssuers(issuers ...string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--auth-issuers", strings.Join(issuers, ","))

		return nil
	}
}

func WithAuthService(service string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--auth-service", service)

		return nil
	}
}

func WithAuthEd25519Keys(path string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--auth-ed25519-keys", path)

		return nil
	}
}

// WithAuthAnonymousScopes grants the given (CSV) granular scopes to requests
// that arrive without a bearer token. Pass "*:read" to enable the writes-only
// auth mode (reads public, writes still require a token).
func WithAuthAnonymousScopes(scopes string) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--auth-anonymous-scopes", scopes)

		return nil
	}
}

func WithCacheRotationThreshold(threshold uint64) testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--cache-rotation-threshold", strconv.FormatUint(threshold, 10))

		return nil
	}
}

func WithSentinelMode() testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--sentinel-mode")

		return nil
	}
}

func WithBloomTestConfig() testservice.InstrumentationFunc {
	return func(ctx context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs(
			"--bloom-volumes-expected-keys", "10000",
			"--bloom-metadata-expected-keys", "1000",
			"--bloom-references-expected-keys", "1000",
		)

		return nil
	}
}

func WithIdempotencyTTL(d time.Duration) testservice.InstrumentationFunc {
	return func(_ context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--idempotency-ttl", d.String())

		return nil
	}
}

func WithIdempotencyEvictionInterval(d time.Duration) testservice.InstrumentationFunc {
	return func(_ context.Context, cfg *testservice.RunConfiguration) error {
		cfg.AppendArgs("--idempotency-eviction-interval", d.String())

		return nil
	}
}
