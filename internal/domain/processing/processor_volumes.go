package processing

import (
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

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
	return collectPostCommitVolumes(s, ledgerName, postings, nil)
}

func collectPostCommitVolumes(s postingScope, ledgerName string, postings []*commonpb.Posting, journal *domain.PreparationReadJournal) (*commonpb.PostCommitVolumes, domain.Describable) {
	volumesByAccount := make(map[string]*commonpb.VolumesByAssets, len(postings))

	var scratch uint256.Int

	if failure := VisitPostingVolumes(s, ledgerName, postings, journal, func(key domain.VolumeKey, vol raftcmdpb.VolumePairReader) {
		vol.GetInput().IntoUint256(&scratch)
		input := commonpb.NewBigUintFromUint256(&scratch)
		vol.GetOutput().IntoUint256(&scratch)
		output := commonpb.NewBigUintFromUint256(&scratch)

		byAssets, ok := volumesByAccount[key.Account]
		if !ok {
			byAssets = &commonpb.VolumesByAssets{}
			volumesByAccount[key.Account] = byAssets
		}
		byAssets.Volumes = append(byAssets.Volumes, &commonpb.VolumeEntry{
			Asset: key.Asset,
			Color: key.Color,
			Volumes: &commonpb.Volumes{
				Input:  input,
				Output: output,
			},
		})
	}); failure != nil {
		return nil, failure
	}

	out := &commonpb.PostCommitVolumes{VolumesByAccount: volumesByAccount}
	out.SortVolumes()

	return out, nil
}

// VisitPostingVolumes reads each resulting volume once in posting order.
// Both execution adapters use the same traversal; the FSM also emits the
// resulting counters in its transaction log.
func VisitPostingVolumes(s postingScope, ledger string, postings []*commonpb.Posting, journal *domain.PreparationReadJournal, visit func(domain.VolumeKey, raftcmdpb.VolumePairReader)) domain.Describable {
	seen := make(map[domain.VolumeKey]struct{})
	for _, posting := range postings {
		for _, account := range [2]string{posting.GetSource(), posting.GetDestination()} {
			key := domain.NewVolumeKey(ledger, account, posting.GetAsset(), posting.GetColor())
			if _, visited := seen[key]; visited {
				continue
			}
			seen[key] = struct{}{}
			if failure := journal.AttributeCall(raftcmdpb.AttributeGet, attrcode.Volume, key); failure != nil {
				return failure
			}
			value, err := readVolumeOrZero(s, key)
			if err != nil {
				return domain.StoreFailure("loading post-commit volume", err)
			}
			if visit != nil {
				visit(key, value)
			}
		}
	}

	return nil
}
