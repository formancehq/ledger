package bloom

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestRebuildPreservesOnlyUncommittedAccountKeys(t *testing.T) {
	t.Parallel()
	for _, initiallyEnabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("initiallyEnabled=%t", initiallyEnabled), func(t *testing.T) {
			t.Parallel()
			cfg := &commonpb.ClusterConfig{
				BloomVolumes:  &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.000001},
				BloomMetadata: &commonpb.BloomTypeConfig{ExpectedKeys: 1000, FpRate: 0.000001},
			}
			var initial *commonpb.ClusterConfig
			if initiallyEnabled {
				initial = cfg
			}
			fs := NewFilterSet(initial, noop.NewMeterProvider().Meter("test"))
			first := attributes.HashU128([]byte("first-pending-account"))
			second := attributes.HashU128([]byte("second-pending-account"))
			for i, key := range []attributes.U128{first, second} {
				updates := &BloomUpdates{Volumes: []attributes.U128{key}, Metadata: []attributes.U128{key}}
				fs.AddPendingCanonicalKeys(uint64((i+1)*10), updates)
				// WriteSet reuses its slices on the next proposal. Retention must own
				// both account kinds rather than borrowing these backing arrays.
				updates.Volumes[0] = attributes.U128{}
				updates.Metadata[0] = attributes.U128{}
			}
			fs.Rebuild(cfg)
			for _, kind := range []byte{dal.SubAttrVolume, dal.SubAttrMetadata} {
				f := fs.FilterForAttrType(kind)
				require.True(t, f.MayContain(first))
				require.True(t, f.MayContain(second))
			}
			require.False(t, fs.IsReady(), "pending replay does not replace the committed-store scan")
			fs.CommitCanonicalKeys(10)
			fs.Rebuild(cfg)
			for _, kind := range []byte{dal.SubAttrVolume, dal.SubAttrMetadata} {
				f := fs.FilterForAttrType(kind)
				require.False(t, f.MayContain(first), "a committed predecessor must no longer be retained")
				require.True(t, f.MayContain(second), "committing one batch must preserve a later pipelined batch")
			}
			fs.CommitCanonicalKeys(20)
			fs.Rebuild(cfg)
			for _, kind := range []byte{dal.SubAttrVolume, dal.SubAttrMetadata} {
				require.False(t, fs.FilterForAttrType(kind).MayContain(second), "committed keys are now owned by the store scan")
			}
		})
	}
}

// Compare key counts at widely different filter capacities. Tracking pending
// writes must copy request-sized hashes rather than scan capacity-sized blocks.
func BenchmarkPendingCanonicalKeys(b *testing.B) {
	for _, capacity := range []uint64{1000, 1_000_000} {
		for _, count := range []int{1, 128} {
			b.Run(fmt.Sprintf("capacity=%d/keys=%d", capacity, count), func(b *testing.B) {
				fs := NewFilterSet(&commonpb.ClusterConfig{
					BloomVolumes:  &commonpb.BloomTypeConfig{ExpectedKeys: capacity, FpRate: 0.01},
					BloomMetadata: &commonpb.BloomTypeConfig{ExpectedKeys: capacity, FpRate: 0.01},
				}, noop.NewMeterProvider().Meter("bench"))
				updates := &BloomUpdates{}
				for i := range count {
					key := attributes.HashU128([]byte(fmt.Sprintf("account-%d", i)))
					updates.Volumes = append(updates.Volumes, key)
					updates.Metadata = append(updates.Metadata, key)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					index := uint64(i + 1)
					fs.AddPendingCanonicalKeys(index, updates)
					fs.CommitCanonicalKeys(index)
				}
			})
		}
	}
}
