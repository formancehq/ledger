package bootstrap

import (
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/node"
)

func TestServiceAdvertiseAddr_WithPort(t *testing.T) {
	t.Parallel()

	cfg := Config{
		RaftConfig: node.NodeConfig{AdvertiseAddr: "10.0.0.1:9000"},
		GRPCPort:   5050,
	}

	require.Equal(t, "10.0.0.1:5050", cfg.ServiceAdvertiseAddr())
}

func TestServiceAdvertiseAddr_WithoutPort(t *testing.T) {
	t.Parallel()

	cfg := Config{
		RaftConfig: node.NodeConfig{AdvertiseAddr: "myhost"},
		GRPCPort:   8080,
	}

	require.Equal(t, "myhost:8080", cfg.ServiceAdvertiseAddr())
}

func TestPeerServiceAdvertiseAddr_UsesPeerPort(t *testing.T) {
	t.Parallel()

	cfg := Config{
		RaftConfig:   node.NodeConfig{AdvertiseAddr: "myhost:7777"},
		GRPCPort:     8888,
		GRPCPeerPort: 9999,
	}

	require.Equal(t, "myhost:9999", cfg.PeerServiceAdvertiseAddr())
}

func TestServiceAdvertiseAddr_RoundTrip(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name      string
		advertise string
		host      string
		want      string
	}{
		{"IPv4", "10.0.0.1:7777", "10.0.0.1", "10.0.0.1:8888"},
		{"hostname with port", "myhost:7777", "myhost", "myhost:8888"},
		{"hostname without port", "myhost", "myhost", "myhost:8888"},
		{"IPv6", "[2001:db8::1]:7777", "2001:db8::1", "[2001:db8::1]:8888"},
		{"IPv6 without port", "2001:db8::1", "2001:db8::1", "[2001:db8::1]:8888"},
		{"IPv6 with zone", "[fe80::1%en0]:7777", "fe80::1%en0", "[fe80::1%en0]:8888"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := Config{
				RaftConfig: node.NodeConfig{AdvertiseAddr: tt.advertise},
				GRPCPort:   8888,
			}
			addr := cfg.ServiceAdvertiseAddr()
			require.Equal(t, tt.want, addr)
			host, port, err := net.SplitHostPort(addr)
			require.NoError(t, err)
			require.Equal(t, tt.host, host)
			require.Equal(t, strconv.Itoa(cfg.GRPCPort), port)
		})
	}
}

// validBaseConfig returns a Config with required fields set so that
// Validate() only fails on the aspect under test.
func validBaseConfig() Config {
	return Config{
		ClusterID:             "test-cluster",
		RaftConfig:            node.NodeConfig{NodeID: 1},
		TLSConfig:             TLSConfig{Mode: TLSModeDisabled},
		ClusterPolicyRevision: 1,
		QueryCheckpointLimit:  10,
		BackupHistoryLimit:    100,
		// The metadata ceilings are required, so the fixture carries the
		// defaults; a case exercising them sets its own values.
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
		KVMaxKeyBytes:               domain.DefaultKVKeyBytes,
		KVMaxValueBytes:             domain.DefaultKVValueBytes,
		TransportConfig: node.TransportConfig{
			Reception: []int{10, 512, 512},
			Send:      []int{10, 512, 512},
		},
		SnapshotSyncConfig: SnapshotSyncConfig{
			SessionTTL:     5 * time.Minute,
			Parallelism:    4,
			RetryCount:     5,
			FileRetryCount: 3,
		},
		HealthConfig: HealthConfig{
			Interval:            30 * time.Second,
			WALThreshold:        0.8,
			DataThreshold:       0.8,
			WALResumeThreshold:  0.75,
			DataResumeThreshold: 0.75,
		},
	}
}

func TestValidateBackupCredentialsKey(t *testing.T) {
	t.Parallel()
	cfg := validBaseConfig()
	cfg.BackupCredentialsKey = "short"
	require.ErrorContains(t, cfg.Validate(), "--backup-credentials-key")
	cfg.BackupCredentialsKey = strings.Repeat("a", 64)
	require.NoError(t, cfg.Validate())
}

func TestValidateHealthCheckInterval(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		interval time.Duration
		wantErr  bool
	}{
		{name: "zero", wantErr: true},
		{name: "negative", interval: -time.Second, wantErr: true},
		{name: "default", interval: 30 * time.Second},
		{name: "smallest positive", interval: time.Nanosecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := validBaseConfig()
			cfg.HealthConfig.Interval = tt.interval
			err := cfg.Validate()
			if tt.wantErr {
				require.EqualError(t, err, "--health-check-interval must be greater than zero")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateClusterSecretRequiresTLS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		clusterSecret string
		tlsMode       TLSMode
		wantErr       string
	}{
		{
			name:          "cluster secret with TLS required",
			clusterSecret: "my-secret",
			tlsMode:       TLSModeRequired,
			wantErr:       "",
		},
		{
			name:          "cluster secret with TLS optional",
			clusterSecret: "my-secret",
			tlsMode:       TLSModeOptional,
			wantErr:       "",
		},
		{
			name:          "cluster secret without TLS",
			clusterSecret: "my-secret",
			tlsMode:       TLSModeDisabled,
			wantErr:       "--cluster-secret requires TLS",
		},
		{
			name:          "no cluster secret without TLS",
			clusterSecret: "",
			tlsMode:       TLSModeDisabled,
			wantErr:       "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := validBaseConfig()
			cfg.ClusterSecret = tt.clusterSecret
			cfg.TLSConfig.Mode = tt.tlsMode
			if tt.tlsMode != TLSModeDisabled {
				// Provide cert/key so the TLS-config validation doesn't trip first.
				cfg.TLSConfig.CertFile = "/tmp/fake.crt"
				cfg.TLSConfig.KeyFile = "/tmp/fake.key"
			}

			err := cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidatePeerGRPCPort(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		grpcPort int
		httpPort int
		peerPort int
		wantErr  string
	}{
		{name: "default", grpcPort: 8888, httpPort: 9000},
		{name: "custom distinct", grpcPort: 9190, httpPort: 9000, peerPort: 9292},
		{name: "public grpc collision", grpcPort: 8888, httpPort: 9000, peerPort: 8888, wantErr: "must differ from --grpc-port"},
		{name: "http collision", grpcPort: 8888, httpPort: 9000, peerPort: 9000, wantErr: "must differ from --http-port"},
		{name: "derived http collision", grpcPort: 8999, httpPort: 9000, wantErr: "must differ from --http-port"},
		{name: "raft collision", grpcPort: 8888, httpPort: 9000, peerPort: 7777, wantErr: "must differ from the Raft bind port"},
		{name: "derived overflow", grpcPort: 65535, httpPort: 9000, wantErr: "between 1 and 65535"},
		{name: "negative peer port", grpcPort: 8888, httpPort: 9000, peerPort: -1, wantErr: "between 1 and 65535"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := validBaseConfig()
			cfg.GRPCPort = tt.grpcPort
			cfg.HTTPPort = tt.httpPort
			cfg.GRPCPeerPort = tt.peerPort
			cfg.RaftConfig.BindAddr = "0.0.0.0:7777"
			err := cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

func TestValidateClusterPolicyFields(t *testing.T) {
	t.Parallel()

	t.Run("zero revision rejected", func(t *testing.T) {
		t.Parallel()

		cfg := validBaseConfig()
		cfg.ClusterPolicyRevision = 0
		require.ErrorContains(t, cfg.Validate(), "--cluster-policy-revision must be greater than zero")
	})

	t.Run("zero query checkpoint limit rejected", func(t *testing.T) {
		t.Parallel()

		cfg := validBaseConfig()
		cfg.QueryCheckpointLimit = 0
		require.ErrorContains(t, cfg.Validate(), "--query-checkpoint-limit must be greater than zero")
	})

	t.Run("zero backup history limit rejected", func(t *testing.T) {
		t.Parallel()
		cfg := validBaseConfig()
		cfg.BackupHistoryLimit = 0
		require.ErrorContains(t, cfg.Validate(), "--backup-history-limit must be greater than zero")
	})

	t.Run("negative idempotency TTL rejected", func(t *testing.T) {
		t.Parallel()

		cfg := validBaseConfig()
		cfg.IdempotencyTTL = -time.Second
		require.ErrorContains(t, cfg.Validate(), "--idempotency-ttl must not be negative")
	})

	for _, ttl := range []time.Duration{time.Nanosecond, 999 * time.Nanosecond} {
		t.Run("submicrosecond idempotency TTL "+ttl.String()+" rejected", func(t *testing.T) {
			t.Parallel()

			cfg := validBaseConfig()
			cfg.IdempotencyTTL = ttl
			require.ErrorContains(t, cfg.Validate(), "--idempotency-ttl must be 0 or at least 1µs")
		})
	}
}

func TestValidateTLSConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		mode              TLSMode
		cert              string
		key               string
		ca                string
		requireClientCert bool
		wantErr           string
	}{
		{
			name:    "disabled requires nothing",
			mode:    TLSModeDisabled,
			wantErr: "",
		},
		{
			name:    "optional requires cert and key",
			mode:    TLSModeOptional,
			wantErr: "requires --tls-cert-file",
		},
		{
			name:    "optional with cert and key",
			mode:    TLSModeOptional,
			cert:    "/tmp/fake.crt",
			key:     "/tmp/fake.key",
			wantErr: "",
		},
		{
			name:    "required with cert and key",
			mode:    TLSModeRequired,
			cert:    "/tmp/fake.crt",
			key:     "/tmp/fake.key",
			wantErr: "",
		},
		{
			name:    "unknown mode rejected",
			mode:    TLSMode("invalid"),
			wantErr: "--tls-mode must be one of",
		},
		{
			name:              "require-client-cert without CA rejected",
			mode:              TLSModeRequired,
			cert:              "/tmp/fake.crt",
			key:               "/tmp/fake.key",
			requireClientCert: true,
			wantErr:           "--tls-require-client-cert requires --tls-ca-file",
		},
		{
			name:              "require-client-cert with CA allowed",
			mode:              TLSModeRequired,
			cert:              "/tmp/fake.crt",
			key:               "/tmp/fake.key",
			ca:                "/tmp/fake-ca.crt",
			requireClientCert: true,
			wantErr:           "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := validBaseConfig()
			cfg.TLSConfig.Mode = tt.mode
			cfg.TLSConfig.CertFile = tt.cert
			cfg.TLSConfig.KeyFile = tt.key
			cfg.TLSConfig.CAFile = tt.ca
			cfg.TLSConfig.RequireClientCert = tt.requireClientCert

			err := cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestValidateAuthConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		auth          AuthFlagConfig
		tlsMode       TLSMode
		clusterSecret string
		wantErr       string
	}{
		{
			name:          "auth enabled with issuer over TLS required",
			auth:          AuthFlagConfig{Enabled: true, Issuer: "https://issuer.example.com"},
			tlsMode:       TLSModeRequired,
			clusterSecret: "cluster-secret",
			wantErr:       "",
		},
		{
			name:          "auth enabled with plural issuers only over TLS required",
			auth:          AuthFlagConfig{Enabled: true, Issuers: []string{"https://a.example.com", "https://b.example.com"}},
			tlsMode:       TLSModeRequired,
			clusterSecret: "cluster-secret",
			wantErr:       "",
		},
		{
			name:    "auth enabled with issuer over TLS optional is rejected",
			auth:    AuthFlagConfig{Enabled: true, Issuer: "https://issuer.example.com"},
			tlsMode: TLSModeOptional,
			wantErr: "--auth-enabled requires --tls-mode=required",
		},
		{
			name:          "auth enabled with ed25519 keys file over TLS",
			auth:          AuthFlagConfig{Enabled: true, Ed25519KeysFile: "/path/to/keys"},
			tlsMode:       TLSModeRequired,
			clusterSecret: "cluster-secret",
			wantErr:       "",
		},
		{
			name:          "auth enabled with both issuer and ed25519 over TLS",
			auth:          AuthFlagConfig{Enabled: true, Issuer: "https://issuer.example.com", Ed25519KeysFile: "/path/to/keys"},
			tlsMode:       TLSModeRequired,
			clusterSecret: "cluster-secret",
			wantErr:       "",
		},
		{
			name:    "auth enabled with credentials but TLS disabled",
			auth:    AuthFlagConfig{Enabled: true, Issuer: "https://issuer.example.com"},
			tlsMode: TLSModeDisabled,
			wantErr: "--auth-enabled requires --tls-mode=required",
		},
		{
			name:    "auth enabled without credentials",
			auth:    AuthFlagConfig{Enabled: true},
			tlsMode: TLSModeRequired,
			wantErr: "--auth-enabled requires either",
		},
		{
			name:    "auth enabled without cluster secret",
			auth:    AuthFlagConfig{Enabled: true, Issuer: "https://issuer.example.com"},
			tlsMode: TLSModeRequired,
			wantErr: "--auth-enabled requires --cluster-secret",
		},
		{
			name:    "auth disabled no flags",
			auth:    AuthFlagConfig{},
			tlsMode: TLSModeDisabled,
			wantErr: "",
		},
		{
			name:    "auth disabled with issuer set",
			auth:    AuthFlagConfig{Enabled: false, Issuer: "https://issuer.example.com"},
			tlsMode: TLSModeDisabled,
			wantErr: "--auth-issuer",
		},
		{
			// Clusters already running in this state must keep booting.
			name:    "auth disabled with plural issuers set",
			auth:    AuthFlagConfig{Enabled: false, Issuers: []string{"https://issuer.example.com"}},
			tlsMode: TLSModeDisabled,
			wantErr: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := validBaseConfig()
			cfg.AuthConfig = tt.auth
			cfg.TLSConfig.Mode = tt.tlsMode
			cfg.ClusterSecret = tt.clusterSecret
			if tt.tlsMode.AllowsTLS() {
				// Provide cert/key so the TLS-config validation doesn't trip first.
				cfg.TLSConfig.CertFile = "/tmp/fake.crt"
				cfg.TLSConfig.KeyFile = "/tmp/fake.key"
			}

			err := cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
			}
		})
	}
}

func TestSnapshotSyncConfigValidate(t *testing.T) {
	t.Parallel()

	valid := SnapshotSyncConfig{
		SessionTTL:     5 * time.Minute,
		Parallelism:    4,
		RetryCount:     5,
		FileRetryCount: 3,
	}

	tests := []struct {
		name    string
		mutate  func(*SnapshotSyncConfig)
		wantErr string
	}{
		{
			name:   "valid defaults",
			mutate: func(c *SnapshotSyncConfig) {},
		},
		{
			name:    "parallelism=0 makes errgroup serial — operational failure mode",
			mutate:  func(c *SnapshotSyncConfig) { c.Parallelism = 0 },
			wantErr: "--snapshot-parallelism",
		},
		{
			name:    "parallelism=-1 makes errgroup unlimited — DoS by misconfig",
			mutate:  func(c *SnapshotSyncConfig) { c.Parallelism = -1 },
			wantErr: "--snapshot-parallelism",
		},
		{
			name:    "retry-count=0 makes the loop run zero attempts",
			mutate:  func(c *SnapshotSyncConfig) { c.RetryCount = 0 },
			wantErr: "--snapshot-retry-count",
		},
		{
			name:    "file-retry-count=0",
			mutate:  func(c *SnapshotSyncConfig) { c.FileRetryCount = 0 },
			wantErr: "--snapshot-file-retry-count",
		},
		{
			name:    "session-ttl=0 reaps the session immediately",
			mutate:  func(c *SnapshotSyncConfig) { c.SessionTTL = 0 },
			wantErr: "--snapshot-session-ttl",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := valid
			tt.mutate(&cfg)

			err := cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.Error(t, err)
			require.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestConfigMismatchError_Error(t *testing.T) {
	t.Parallel()

	err := &ConfigMismatchError{
		Field:     "node-id",
		Persisted: "1",
		Current:   "2",
	}

	msg := err.Error()
	require.Contains(t, msg, "node-id")
	require.Contains(t, msg, "persisted=1")
	require.Contains(t, msg, "current=2")
	require.Contains(t, msg, "--unsafe-skip-config-validation")
}

func TestAuthFlagConfigTrustedIssuers(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		auth AuthFlagConfig
		want []string
	}{
		{name: "none", auth: AuthFlagConfig{}, want: []string{}},
		{name: "singular only", auth: AuthFlagConfig{Issuer: "https://a"}, want: []string{"https://a"}},
		{name: "plural only", auth: AuthFlagConfig{Issuers: []string{"https://a", "https://b"}}, want: []string{"https://a", "https://b"}},
		{name: "singular first, duplicates dropped", auth: AuthFlagConfig{Issuer: "https://b", Issuers: []string{"https://a", "https://b", "https://a"}}, want: []string{"https://b", "https://a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, tc.auth.TrustedIssuers())
		})
	}
}
