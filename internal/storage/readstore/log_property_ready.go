package readstore

import (
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

var logPropertyReadyKey = []byte{PrefixInternal, SubInternalLogPropertyIndexReady}

// LogPropertyIndexReadyFrom distinguishes a newly built projection from an RC
// read store whose pre-upgrade cursor skipped historical global postings.
func LogPropertyIndexReadyFrom(reader dal.PebbleGetter) (bool, error) {
	_, closer, err := reader.Get(logPropertyReadyKey)
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	return true, closer.Close()
}

// MarkLogPropertyIndexFresh is called only when the recovered normal indexer
// cursor is zero. Its progress and Raft certificate still gate every read.
func (s *Store) MarkLogPropertyIndexFresh() error {
	progress, err := s.ReadProgress()
	if err != nil {
		return err
	}
	if progress != 0 {
		return fmt.Errorf("cannot mark log property index fresh after native progress %d", progress)
	}
	batch := s.NewBatch()
	if err := batch.SetBytes(logPropertyReadyKey, []byte{1}); err != nil {
		_ = batch.Cancel()

		return err
	}

	if err := batch.Commit(); err != nil {
		return err
	}
	// This peer store has no WAL. Make the generation marker durable before
	// normal progress can advance, so a restart never loses the marker while
	// retaining later indexed rows and their cursor.
	return s.db.Flush()
}
