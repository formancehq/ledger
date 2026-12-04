package query

import (
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ListBackupHistory returns terminal cluster-local jobs newest first.
// Zero reads all retained entries; the caller bounds a positive limit using
// the committed cluster policy.
func ListBackupHistory(reader dal.PebbleReader, limit uint64) ([]*raftcmdpb.BackupJob, error) {
	prefix := []byte{dal.ZoneClusterTransient, dal.SubTransientBackupJobHistory}
	iter, err := reader.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: []byte{prefix[0], prefix[1] + 1}})
	if err != nil {
		return nil, fmt.Errorf("create backup history iterator: %w", err)
	}
	entries := make([]*raftcmdpb.BackupJob, 0)
	for ok := iter.Last(); ok && (limit == 0 || uint64(len(entries)) < limit); ok = iter.Prev() {
		value, err := iter.ValueAndErr()
		if err != nil {
			_ = iter.Close() // Preserve the read error.

			return nil, fmt.Errorf("read backup history: %w", err)
		}
		job := &raftcmdpb.BackupJob{}
		if err := job.UnmarshalVT(value); err != nil {
			_ = iter.Close() // Preserve the decode error.

			return nil, fmt.Errorf("decode backup history: %w", err)
		}
		entries = append(entries, job)
	}
	if err := iter.Error(); err != nil {
		_ = iter.Close() // Preserve the iterator error.

		return nil, err
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}

	return entries, nil
}
