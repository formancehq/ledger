package state

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/pkg/blockedbloom"
)

// AuditReplayConfig sizes the checker's disposable audit replay resources.
type AuditReplayConfig struct {
	BlockCacheBytes           int64
	MemTableBytes             uint64
	RotationInterval          uint64
	VolumeBloomBytes          uint64
	AccountMetadataBloomBytes uint64
	ReferenceBloomBytes       uint64
	TransactionBloomBytes     uint64
	OtherBloomBytes           uint64
}

func DefaultAuditReplayConfig() AuditReplayConfig {
	return AuditReplayConfig{
		BlockCacheBytes:           16 << 20,
		MemTableBytes:             16 << 20,
		RotationInterval:          5000,
		VolumeBloomBytes:          256 << 10,
		AccountMetadataBloomBytes: 256 << 10,
		ReferenceBloomBytes:       1 << 20,
		TransactionBloomBytes:     256 << 10,
		OtherBloomBytes:           16 << 10,
	}
}

func (c AuditReplayConfig) Validate() error {
	const (
		minPebbleBytes      = 1 << 20
		maxPebbleBytes      = 1 << 30
		maxRotationInterval = 1_000_000_000
		blockBytes          = blockedbloom.BlockBits / 8
		maxBloomBytes       = 64 << 20
	)
	if c.BlockCacheBytes < minPebbleBytes || c.BlockCacheBytes > maxPebbleBytes {
		return fmt.Errorf("block-cache-size must be between 1 MiB and 1 GiB, got %d bytes", c.BlockCacheBytes)
	}
	if c.MemTableBytes < minPebbleBytes || c.MemTableBytes > maxPebbleBytes {
		return fmt.Errorf("memtable-size must be between 1 MiB and 1 GiB, got %d bytes", c.MemTableBytes)
	}
	if c.RotationInterval < 1 || c.RotationInterval > maxRotationInterval {
		return fmt.Errorf("rotation-interval must be between 1 and %d proposals, got %d", maxRotationInterval, c.RotationInterval)
	}
	for _, size := range []struct {
		name  string
		bytes uint64
	}{
		{"volume-bloom-size", c.VolumeBloomBytes},
		{"account-metadata-bloom-size", c.AccountMetadataBloomBytes},
		{"reference-bloom-size", c.ReferenceBloomBytes},
		{"transaction-bloom-size", c.TransactionBloomBytes},
		{"other-bloom-size", c.OtherBloomBytes},
	} {
		if size.bytes > maxBloomBytes || size.bytes%blockBytes != 0 {
			return fmt.Errorf("%s must be a multiple of %d bytes up to 64 MiB (0 disables it), got %d bytes", size.name, blockBytes, size.bytes)
		}
	}

	return nil
}
