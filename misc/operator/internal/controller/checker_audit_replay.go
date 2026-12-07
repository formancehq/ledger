package controller

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

type checkerAuditReplaySetting struct {
	field    string
	env      string
	value    *int64
	min      int64
	max      int64
	multiple int64
}

func checkerAuditReplaySettings(config *ledgerv1alpha1.CheckerAuditReplayConfig) [8]checkerAuditReplaySetting {
	const (
		minPebbleBytes      = 1 << 20
		maxPebbleBytes      = 1 << 30
		maxRotationInterval = 1_000_000_000
		maxBloomBytes       = 64 << 20
		bloomBlockBytes     = 64
	)

	return [8]checkerAuditReplaySetting{
		{"blockCacheBytes", "CHECKER_AUDIT_REPLAY_BLOCK_CACHE_SIZE", config.BlockCacheBytes, minPebbleBytes, maxPebbleBytes, 1},
		{"memTableBytes", "CHECKER_AUDIT_REPLAY_MEMTABLE_SIZE", config.MemTableBytes, minPebbleBytes, maxPebbleBytes, 1},
		{"rotationInterval", "CHECKER_AUDIT_REPLAY_ROTATION_INTERVAL", config.RotationInterval, 1, maxRotationInterval, 1},
		{"volumeBloomBytes", "CHECKER_AUDIT_REPLAY_VOLUME_BLOOM_SIZE", config.VolumeBloomBytes, 0, maxBloomBytes, bloomBlockBytes},
		{"accountMetadataBloomBytes", "CHECKER_AUDIT_REPLAY_ACCOUNT_METADATA_BLOOM_SIZE", config.AccountMetadataBloomBytes, 0, maxBloomBytes, bloomBlockBytes},
		{"referenceBloomBytes", "CHECKER_AUDIT_REPLAY_REFERENCE_BLOOM_SIZE", config.ReferenceBloomBytes, 0, maxBloomBytes, bloomBlockBytes},
		{"transactionBloomBytes", "CHECKER_AUDIT_REPLAY_TRANSACTION_BLOOM_SIZE", config.TransactionBloomBytes, 0, maxBloomBytes, bloomBlockBytes},
		{"otherBloomBytes", "CHECKER_AUDIT_REPLAY_OTHER_BLOOM_SIZE", config.OtherBloomBytes, 0, maxBloomBytes, bloomBlockBytes},
	}
}

func appendCheckerAuditReplayEnvVars(envs []corev1.EnvVar, config *ledgerv1alpha1.CheckerAuditReplayConfig) []corev1.EnvVar {
	if config == nil {
		return envs
	}
	for _, setting := range checkerAuditReplaySettings(config) {
		envs = appendIfInt64(envs, setting.env, setting.value)
	}

	return envs
}

func validateCheckerAuditReplay(config *ledgerv1alpha1.CheckerAuditReplayConfig) error {
	if config == nil {
		return nil
	}
	for _, setting := range checkerAuditReplaySettings(config) {
		if setting.value == nil {
			continue
		}
		value := *setting.value
		if value < setting.min || value > setting.max {
			return fmt.Errorf("spec.checkerAuditReplay.%s must be between %d and %d, got %d", setting.field, setting.min, setting.max, value)
		}
		if value%setting.multiple != 0 {
			return fmt.Errorf("spec.checkerAuditReplay.%s must be a multiple of %d bytes, got %d", setting.field, setting.multiple, value)
		}
	}

	return nil
}
