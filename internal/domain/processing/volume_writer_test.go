package processing

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// volumeWriterTestAccessor decorates the existing accessor fixture with the
// optional lifecycle writer, which has no mockgen-managed implementation.
type volumeWriterTestAccessor struct {
	*kindStub[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]

	write func(domain.VolumeKey, *raftcmdpb.VolumePair) error
}

func (a *volumeWriterTestAccessor) PutVolume(key domain.VolumeKey, value *raftcmdpb.VolumePair) error {
	return a.write(key, value)
}

func TestVolumeWriterOrderOverlayCommitOrDiscard(t *testing.T) {
	t.Parallel()
	for _, commit := range []bool{false, true} {
		name := "discard"
		if commit {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stubs := wireOverlayParent(gomock.NewController(t))
			overlay := newOrderOverlayScope(stubs.parent)
			key := domain.NewVolumeKey("ledger", "account", "USD", "")
			first := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)}
			final := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(5)}
			calls := 0
			parent := &volumeWriterTestAccessor{
				kindStub: stubs.volumes,
				write: func(actual domain.VolumeKey, value *raftcmdpb.VolumePair) error {
					calls++
					require.Equal(t, key, actual)
					require.Same(t, final, value, "only the successful order's final cell state reaches lifecycle tracking")

					return nil
				},
			}
			stubs.volumes.onPut(func(domain.VolumeKey, *raftcmdpb.VolumePair) { t.Fatal("generic Put bypassed lifecycle tracking") })
			overlay.volumes = &stagedVolumeAccessor{newStagedAccessor(parent, func(v *raftcmdpb.VolumePair) raftcmdpb.VolumePairReader { return v.AsReader() })}
			require.NoError(t, putVolume(overlay.Volumes(), key, first))
			require.NoError(t, putVolume(overlay.Volumes(), key, final))
			read, err := overlay.Volumes().Get(key)
			require.NoError(t, err)
			require.Equal(t, "10", read.Mutate().GetInput().ToBigInt().String())
			require.Zero(t, calls, "staging must not publish volume or lifecycle effects")
			if commit {
				require.NoError(t, overlay.Commit())
				require.Equal(t, 1, calls)
			} else {
				// ProcessOrders discards skipped orders without Commit. A later
				// order must not flush the discarded order's pending transitions.
				next := newOrderOverlayScope(stubs.parent)
				require.NoError(t, next.Commit())
				require.Zero(t, calls)
			}
		})
	}
}

func TestVolumeWriterOrderOverlayPropagatesWriteError(t *testing.T) {
	t.Parallel()
	stubs := wireOverlayParent(gomock.NewController(t))
	overlay := newOrderOverlayScope(stubs.parent)
	failure := errors.New("covered volume read failed")
	calls := 0
	parent := &volumeWriterTestAccessor{
		kindStub: stubs.volumes,
		write: func(domain.VolumeKey, *raftcmdpb.VolumePair) error {
			calls++

			return failure
		},
	}
	overlay.volumes = &stagedVolumeAccessor{newStagedAccessor(parent, func(v *raftcmdpb.VolumePair) raftcmdpb.VolumePairReader { return v.AsReader() })}
	require.NoError(t, putVolume(overlay.Volumes(), domain.NewVolumeKey("ledger", "account", "USD", ""), &raftcmdpb.VolumePair{}))
	require.Zero(t, calls)
	require.ErrorIs(t, overlay.Commit(), failure)
	require.Equal(t, 1, calls)
}
