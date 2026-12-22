package dal

import (
	"context"
	"fmt"
)

// Keep compaction bounded to one data family at a time.
var allCompactPrefixes = [][]byte{
	DefaultBucketKey(BucketZoneHistory),
	DefaultBucketKey(BucketZoneAttributes),
	DefaultBucketKey(BucketZoneCache),
	DefaultBucketKey(BucketZonePerLedger),
	DefaultBucketKey(BucketZoneIdempotency),
	DefaultBucketKey(BucketZoneSettings),
	{ZoneClusterRetained},
	{ZoneClusterTransient},
	{ZoneClusterPersistent},
}

// compactRange compacts the single key range [start, end) under dbMu.RLock,
// returning ErrStoreClosed if the DB has been closed or swapped by a restore.
// Holding the lock for one Compact call bounds a concurrent Close/RestoreCheckpoint
// wait to a single prefix compaction.
func (s *Store) compactRange(start, end []byte) error {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	db := s.getDB()
	if db == nil {
		return ErrStoreClosed
	}

	return db.Compact(context.Background(), start, end, false)
}

// CompactAll runs a synchronous prefix-by-prefix compaction of the entire
// Pebble keyspace, blocking until all prefixes are compacted.
// Returns the first error encountered (including ErrStoreClosed if the store closes).
func (s *Store) CompactAll() error {
	for _, prefix := range allCompactPrefixes {
		if err := s.compactRange(prefix, PrefixUpperBound(prefix)); err != nil {
			return fmt.Errorf("compacting prefix %x: %w", prefix, err)
		}
	}

	return nil
}
