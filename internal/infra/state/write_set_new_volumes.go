package state

import (
	"sort"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
)

// NewVolumeCounts counts final newly created cells, including distinct colors.
// Derived volume updates contain each full key once, regardless of order count.
func (b *WriteSet) NewVolumeCounts() []*auditpb.NewVolumeCount {
	counts := make(map[string]uint64)
	for _, update := range b.volumeUpdates {
		if !update.Old.IsDefined() {
			counts[update.Key.LedgerName]++
		}
	}
	for _, ledger := range b.deletedLedgers {
		delete(counts, ledger)
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)
	result := make([]*auditpb.NewVolumeCount, 0, len(names))
	for _, name := range names {
		result = append(result, &auditpb.NewVolumeCount{Ledger: name, Count: counts[name]})
	}

	return result
}
