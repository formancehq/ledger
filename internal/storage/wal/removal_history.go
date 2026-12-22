package wal

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

type removedIdentity struct {
	nodeID     uint64
	instanceID [membership.InstanceIDLen]byte
}

// removalHistory is immutable once published. Keeping the canonical order
// avoids copying and sorting the registry on route or role changes.
type removalHistory struct {
	byIdentity map[removedIdentity]*raftcmdpb.RemovedMemberEntry
	records    []*raftcmdpb.RemovedMemberEntry
	pending    []*raftcmdpb.RemovedMemberEntry
}

func (h removalHistory) with(entries []*raftcmdpb.RemovedMemberEntry) (removalHistory, error) {
	out := h
	changed := false
	for _, entry := range entries {
		if entry.GetNodeId() == 0 {
			return removalHistory{}, errors.New("removed member has no node ID")
		}
		if err := membership.ValidateInstanceID(entry.GetInstanceId()); err != nil {
			return removalHistory{}, fmt.Errorf("invalid removed member %d: %w", entry.GetNodeId(), err)
		}
		key := removedIdentity{entry.GetNodeId(), [membership.InstanceIDLen]byte(entry.GetInstanceId())}
		if current, exists := out.byIdentity[key]; exists {
			if current.GetReplicated() || !entry.GetReplicated() {
				continue
			}
			// A confirmation can arrive in the log or a snapshot. Preserve
			// the original local removal metadata and never reopen it.
			entry = proto.CloneOf(current)
			entry.Replicated = true
		}
		if !changed {
			out.byIdentity = make(map[removedIdentity]*raftcmdpb.RemovedMemberEntry, len(h.byIdentity)+len(entries))
			maps.Copy(out.byIdentity, h.byIdentity)
			changed = true
		}
		out.byIdentity[key] = entry
	}

	if changed {
		out.records = slices.Collect(maps.Values(out.byIdentity))
		slices.SortFunc(out.records, func(a, b *raftcmdpb.RemovedMemberEntry) int {
			if order := cmp.Compare(a.GetNodeId(), b.GetNodeId()); order != 0 {
				return order
			}

			return bytes.Compare(a.GetInstanceId(), b.GetInstanceId())
		})
		out.pending = nil
		for _, entry := range out.records {
			if entry.GetReason() == "force" && !entry.GetReplicated() {
				out.pending = append(out.pending, entry)
			}
		}
	}

	return out, nil
}
