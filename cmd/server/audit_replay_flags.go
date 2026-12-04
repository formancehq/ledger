package server

import (
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/bytesize"
)

const (
	auditReplayFlagPrefix         = "checker-audit-replay-"
	auditReplayBlockCacheFlag     = auditReplayFlagPrefix + "block-cache-size"
	auditReplayMemTableFlag       = auditReplayFlagPrefix + "memtable-size"
	auditReplayRotationFlag       = auditReplayFlagPrefix + "rotation-interval"
	auditReplayVolumeBloomFlag    = auditReplayFlagPrefix + "volume-bloom-size"
	auditReplayMetadataBloomFlag  = auditReplayFlagPrefix + "account-metadata-bloom-size"
	auditReplayReferenceBloomFlag = auditReplayFlagPrefix + "reference-bloom-size"
	auditReplayTxnBloomFlag       = auditReplayFlagPrefix + "transaction-bloom-size"
	auditReplayOtherBloomFlag     = auditReplayFlagPrefix + "other-bloom-size"
)

func registerAuditReplayFlags(cmd *cobra.Command) {
	cfg := state.DefaultAuditReplayConfig()
	sizeFlag := func(name string, size uint64, usage string) {
		bytesize.ByteSizeVar(cmd, new(bytesize.ByteSize), name, bytesize.ByteSize(size), usage) // #nosec G115 -- The hard-coded replay defaults are under 1 GiB.
	}

	bytesize.ByteSizeVar(cmd, new(bytesize.ByteSize), auditReplayBlockCacheFlag, bytesize.ByteSize(cfg.BlockCacheBytes), "Pebble block-cache size for the checker audit replay store")
	sizeFlag(auditReplayMemTableFlag, cfg.MemTableBytes, "Size of one Pebble memtable in the checker audit replay store")
	cmd.Flags().Uint64(auditReplayRotationFlag, cfg.RotationInterval, "Number of audited proposals between checker audit replay cache rotations")
	sizeFlag(auditReplayVolumeBloomFlag, cfg.VolumeBloomBytes, "Checker audit replay Bloom filter size for volumes (0 disables)")
	sizeFlag(auditReplayMetadataBloomFlag, cfg.AccountMetadataBloomBytes, "Checker audit replay Bloom filter size for account metadata (0 disables)")
	sizeFlag(auditReplayReferenceBloomFlag, cfg.ReferenceBloomBytes, "Checker audit replay Bloom filter size for transaction references (0 disables)")
	sizeFlag(auditReplayTxnBloomFlag, cfg.TransactionBloomBytes, "Checker audit replay Bloom filter size for transaction states (0 disables)")
	sizeFlag(auditReplayOtherBloomFlag, cfg.OtherBloomBytes, "Checker audit replay Bloom filter size per remaining attribute type (0 disables)")
}

func loadAuditReplayConfig(cmd *cobra.Command) (state.AuditReplayConfig, error) {
	if cmd.Flags().Lookup(auditReplayRotationFlag) == nil {
		return state.DefaultAuditReplayConfig(), nil
	}

	rotation, err := cmd.Flags().GetUint64(auditReplayRotationFlag)
	if err != nil {
		return state.AuditReplayConfig{}, err
	}

	return state.AuditReplayConfig{
		BlockCacheBytes:           bytesize.Get(cmd, auditReplayBlockCacheFlag).Int64(),
		MemTableBytes:             bytesize.Get(cmd, auditReplayMemTableFlag).Uint64(),
		RotationInterval:          rotation,
		VolumeBloomBytes:          bytesize.Get(cmd, auditReplayVolumeBloomFlag).Uint64(),
		AccountMetadataBloomBytes: bytesize.Get(cmd, auditReplayMetadataBloomFlag).Uint64(),
		ReferenceBloomBytes:       bytesize.Get(cmd, auditReplayReferenceBloomFlag).Uint64(),
		TransactionBloomBytes:     bytesize.Get(cmd, auditReplayTxnBloomFlag).Uint64(),
		OtherBloomBytes:           bytesize.Get(cmd, auditReplayOtherBloomFlag).Uint64(),
	}, nil
}
