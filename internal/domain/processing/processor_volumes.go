package processing

import (
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// postingVolumes references the final pairs staged for one posting to two
// distinct accounts. The log gets its own values before the next order runs.
type postingVolumes struct {
	source      *raftcmdpb.VolumePair
	destination *raftcmdpb.VolumePair
}

func (v postingVolumes) postCommitVolumes(posting *commonpb.Posting) *commonpb.PostCommitVolumes {
	asset, color := posting.GetAsset(), posting.GetColor()
	var scratch uint256.Int

	return &commonpb.PostCommitVolumes{VolumesByAccount: map[string]*commonpb.VolumesByAssets{
		posting.GetSource(): {Volumes: []*commonpb.VolumeEntry{
			newPostCommitVolumeEntry(asset, color, v.source.GetInput(), v.source.GetOutput(), &scratch),
		}},
		posting.GetDestination(): {Volumes: []*commonpb.VolumeEntry{
			newPostCommitVolumeEntry(asset, color, v.destination.GetInput(), v.destination.GetOutput(), &scratch),
		}},
	}}
}

func newPostCommitVolumeEntry(asset, color string, input, output commonpb.Uint256Reader, scratch *uint256.Int) *commonpb.VolumeEntry {
	input.IntoUint256(scratch)
	in := commonpb.NewBigUintFromUint256(scratch)
	output.IntoUint256(scratch)

	return &commonpb.VolumeEntry{
		Asset: asset,
		Color: color,
		Volumes: &commonpb.Volumes{
			Input:  in,
			Output: commonpb.NewBigUintFromUint256(scratch),
		},
	}
}

// buildPostCommitVolumes computes the post-commit volumes for all
// (account, asset, color) tuples involved in the given postings. It reads the
// current volume state from the in-memory store (after postings have been
// applied) and converts Known values into concrete Input/Output values as big
// integer strings.
//
// The returned VolumesByAssets list is sorted by (asset, color) ascending so
// the response is deterministic across reads.
//
// Reads go through readVolumeOrZero: a declared-but-absent key (domain.ErrNotFound)
// is reported as a zero balance, while an admission-contract violation — notably
// *state.ErrCoverageMiss (invariants #6/#9), impossible by design under a correct
// preload — propagates verbatim so the audit chain records COVERAGE_MISS rather
// than a storage fault (EN-1379). Any other error is wrapped as ErrStorageOperation.
// Either way the order is rejected loudly (invariant #7) rather than returned to
// the client as a silently truncated volume map (EN-1440). Two nodes must not emit
// divergent PCV payloads for the same applied index, so a non-NotFound store error
// is always surfaced. This mirrors applyPosting, which reads the same
// source+destination keys.
func buildPostCommitVolumes(s Scope, ledgerName string, postings []*commonpb.Posting) (*commonpb.PostCommitVolumes, domain.Describable) {
	type tuple struct {
		account string
		asset   string
		color   string
	}

	seen := make(map[tuple]struct{})

	var tuples []tuple

	add := func(t tuple) {
		if _, ok := seen[t]; ok {
			return
		}
		seen[t] = struct{}{}
		tuples = append(tuples, t)
	}

	for _, p := range postings {
		color := p.GetColor()
		add(tuple{account: p.GetSource(), asset: p.GetAsset(), color: color})
		add(tuple{account: p.GetDestination(), asset: p.GetAsset(), color: color})
	}

	volumesByAccount := make(map[string]*commonpb.VolumesByAssets, len(tuples))
	var scratch uint256.Int

	for _, t := range tuples {
		vol, err := readVolumeOrZero(s, domain.NewVolumeKey(ledgerName, t.account, t.asset, t.color))
		if err != nil {
			return nil, domain.StoreFailure("loading post-commit volume", err)
		}

		byAssets, ok := volumesByAccount[t.account]
		if !ok {
			byAssets = &commonpb.VolumesByAssets{}
			volumesByAccount[t.account] = byAssets
		}
		byAssets.Volumes = append(byAssets.Volumes, newPostCommitVolumeEntry(t.asset, t.color, vol.GetInput(), vol.GetOutput(), &scratch))
	}

	out := &commonpb.PostCommitVolumes{VolumesByAccount: volumesByAccount}
	out.SortVolumes()

	return out, nil
}
