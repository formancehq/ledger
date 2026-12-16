package usagebuilder

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

func TestAccountVolumeCountsCostShape(t *testing.T) {
	t.Parallel()
	for _, cells := range []int{1, 1000} {
		t.Run(fmt.Sprintf("cells_%d", cells), func(t *testing.T) {
			t.Parallel()
			store, err := usagestore.New(t.TempDir(), logging.NopZap(), usagestore.DefaultConfig())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close()) })
			builder := &Builder{usageStore: store}
			state, entry := newBatchState(), newEntryVolumeState()
			volumes := make([]*commonpb.TouchedVolume, cells)
			for i := range volumes {
				volumes[i] = &commonpb.TouchedVolume{Account: "alice", Asset: fmt.Sprintf("asset-%d", i/2), Color: fmt.Sprintf("color-%d", i%2)}
			}
			annotations := logVolumeAnnotations{newKept: volumes}
			for range 5 {
				applyVolumeAnnotations("ledger", annotations, state, entry)
			}
			require.Len(t, state.accountVolumes, 1, "new projection state scales with accounts, not cells or repeated logs")
			require.Len(t, entry.seenNewKept, cells, "distinct asset/color cells remain independently counted")
			require.Equal(t, counterDelta(cells), state.accountVolumes[accountKey{ledger: "ledger", account: "alice"}].delta)
			require.NoError(t, builder.commitBatch(state, 1))
			count, err := store.GetAccountVolumeCount("ledger", "alice")
			require.NoError(t, err)
			require.Equal(t, uint64(cells), count)

			state, entry = newBatchState(), newEntryVolumeState()
			applyVolumeAnnotations("ledger", logVolumeAnnotations{purgedAccounts: []string{"alice", "alice"}}, state, entry)
			require.NoError(t, builder.closeAccounts(state, entry))
			require.Len(t, state.accountVolumes, 1, "closure needs one account slot regardless of persisted cell count")
			require.Empty(t, entry.seenPurged, "closure must not enumerate residual cells")
			require.Equal(t, -counterDelta(cells), state.counters["ledger"][usagestore.CounterVolume])
			require.NoError(t, builder.commitBatch(state, 2))
			count, err = store.GetAccountVolumeCount("ledger", "alice")
			require.NoError(t, err)
			require.Zero(t, count)
			count, err = store.GetCounter("ledger", usagestore.CounterEphemeralEvicted)
			require.NoError(t, err)
			require.Equal(t, uint64(cells), count)
		})
	}
}

// BenchmarkAccountVolumeCountsFold measures two committed audit batches:
// creation of four cells per account, followed by metadata-only closure.
// Store initialization and input construction are outside the measured region.
func BenchmarkAccountVolumeCountsFold(b *testing.B) {
	for _, accounts := range []int{100, 1000} {
		b.Run(fmt.Sprintf("accounts_%d", accounts), func(b *testing.B) {
			store, err := usagestore.New(b.TempDir(), logging.NopZap(), usagestore.DefaultConfig())
			require.NoError(b, err)
			b.Cleanup(func() { require.NoError(b, store.Close()) })
			builder := &Builder{usageStore: store}
			volumes := make([]*commonpb.TouchedVolume, 0, accounts*4)
			closed := make([]string, accounts)
			for account := range accounts {
				name := fmt.Sprintf("account-%06d", account)
				closed[account] = name
				for cell := range 4 {
					volumes = append(volumes, &commonpb.TouchedVolume{Account: name, Asset: fmt.Sprintf("asset-%d", cell/2), Color: fmt.Sprintf("color-%d", cell%2)})
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := range b.N {
				state, entry := newBatchState(), newEntryVolumeState()
				applyVolumeAnnotations("ledger", logVolumeAnnotations{newKept: volumes}, state, entry)
				require.NoError(b, builder.closeAccounts(state, entry))
				require.NoError(b, builder.commitBatch(state, uint64(iteration*2+1)))
				state, entry = newBatchState(), newEntryVolumeState()
				applyVolumeAnnotations("ledger", logVolumeAnnotations{purgedAccounts: closed}, state, entry)
				require.NoError(b, builder.closeAccounts(state, entry))
				require.NoError(b, builder.commitBatch(state, uint64(iteration*2+2)))
			}
			b.StopTimer()
			b.ReportMetric(float64(accounts), "accounts/op")
			b.ReportMetric(float64(accounts*4), "cells/op")
		})
	}
}
