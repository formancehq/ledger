package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/go-libs/v5/pkg/service"

	"github.com/formancehq/ledger/v3/internal/application/check/auditreplay"
)

func TestLoadConfigAuditReplayDefaultsAndOverrides(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		args []string
		want auditreplay.Config
	}{
		{
			name: "defaults",
			want: auditreplay.Config{
				BlockCacheBytes:           16 << 20,
				MemTableBytes:             16 << 20,
				RotationInterval:          5000,
				VolumeBloomBytes:          256 << 10,
				AccountMetadataBloomBytes: 256 << 10,
				ReferenceBloomBytes:       1 << 20,
				TransactionBloomBytes:     256 << 10,
				OtherBloomBytes:           16 << 10,
			},
		},
		{
			name: "overrides",
			args: []string{
				"--checker-audit-replay-block-cache-size=8Mi",
				"--checker-audit-replay-memtable-size=4Mi",
				"--checker-audit-replay-rotation-interval=20",
				"--checker-audit-replay-volume-bloom-size=0",
				"--checker-audit-replay-account-metadata-bloom-size=64Ki",
				"--checker-audit-replay-reference-bloom-size=128Ki",
				"--checker-audit-replay-transaction-bloom-size=32Ki",
				"--checker-audit-replay-other-bloom-size=64",
			},
			want: auditreplay.Config{
				BlockCacheBytes:           8 << 20,
				MemTableBytes:             4 << 20,
				RotationInterval:          20,
				VolumeBloomBytes:          0,
				AccountMetadataBloomBytes: 64 << 10,
				ReferenceBloomBytes:       128 << 10,
				TransactionBloomBytes:     32 << 10,
				OtherBloomBytes:           64,
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cmd := NewRunCommand()
			require.NoError(t, cmd.ParseFlags(append([]string{"--node-id=1", "--cluster-id=audit-replay-test"}, tt.args...)))
			cfg, err := LoadConfig(t.Context(), cmd)
			require.NoError(t, err)
			require.NoError(t, cfg.Validate())
			require.Equal(t, tt.want, cfg.EffectiveAuditReplayConfig())
		})
	}
}

func TestLoadConfigAuditReplayEnvironment(t *testing.T) {
	t.Setenv("CHECKER_AUDIT_REPLAY_MEMTABLE_SIZE", "8Mi")
	t.Setenv("CHECKER_AUDIT_REPLAY_ROTATION_INTERVAL", "50")

	cmd := NewRunCommand()
	require.NoError(t, cmd.ParseFlags([]string{"--node-id=1", "--cluster-id=audit-replay-test", "--checker-audit-replay-rotation-interval=20"}))
	require.NoError(t, service.BindEnvToCommandWithError(cmd))
	cfg, err := LoadConfig(t.Context(), cmd)
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())

	require.Equal(t, uint64(8<<20), cfg.EffectiveAuditReplayConfig().MemTableBytes)
	require.Equal(t, uint64(20), cfg.EffectiveAuditReplayConfig().RotationInterval)
}

func TestLoadConfigRejectsInvalidAuditReplaySettings(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		flag  string
		value string
	}{
		{flag: "block-cache-size", value: "0"},
		{flag: "memtable-size", value: "2Gi"},
		{flag: "rotation-interval", value: "0"},
		{flag: "volume-bloom-size", value: "65"},
		{flag: "account-metadata-bloom-size", value: "128Mi"},
		{flag: "reference-bloom-size", value: "1"},
		{flag: "transaction-bloom-size", value: "128Mi"},
		{flag: "other-bloom-size", value: "1"},
	} {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			cmd := NewRunCommand()
			require.NoError(t, cmd.ParseFlags([]string{"--node-id=1", "--cluster-id=audit-replay-test", "--checker-audit-replay-" + tt.flag + "=" + tt.value}))
			cfg, err := LoadConfig(t.Context(), cmd)
			require.NoError(t, err)
			require.ErrorContains(t, cfg.Validate(), tt.flag)
		})
	}
}
