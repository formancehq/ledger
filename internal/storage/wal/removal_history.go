package wal

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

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
		if _, exists := out.byIdentity[key]; exists {
			continue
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
	}

	return out, nil
}
