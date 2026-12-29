package readstore

import (
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/pebblemetrics"
)

// GetMetrics returns the current Pebble metrics for the read index as a proto message.
func (s *Store) GetMetrics() *servicepb.PebbleMetrics {
	return pebblemetrics.ToProto(s.db.Metrics())
}
