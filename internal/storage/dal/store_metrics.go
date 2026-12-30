package dal

import "github.com/formancehq/ledger/v3/internal/storage/pebblemetrics"

// GetMetrics returns the current metrics from the Pebble database as proto message.
// Implements store.MetricsProvider interface.
func (s *Store) GetMetrics() any {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	db := s.getDB()
	if db == nil {
		return nil
	}

	return pebblemetrics.ToProto(db.Metrics())
}
