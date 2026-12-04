package node

import (
	"fmt"

	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
)

// recoverForceRemoveIntent runs before admission and peer reconciliation.
// Durable ConfState determines whether the unlogged removal took effect.
func recoverForceRemoveIntent(cs *raftpb.ConfState, peers *membership.Membership) error {
	intent, err := peers.PeerStore().ReadForceRemoveIntent()
	if err != nil {
		return fmt.Errorf("reading force-remove intent: %w", err)
	}
	if intent == nil {
		return nil
	}
	if !confStateContainsNode(cs, intent.NodeID) {
		if err := peers.CompleteForceRemove(intent.NodeID, intent.InstanceID, intent.RemovedAt); err != nil {
			return fmt.Errorf("repairing force-remove tombstone: %w", err)
		}
		if err := peers.PeerStore().SyncWAL(); err != nil {
			return fmt.Errorf("syncing repaired force-remove tombstone: %w", err)
		}

		return nil
	}
	if err := peers.PeerStore().ClearForceRemoveIntent(); err != nil {
		return fmt.Errorf("clearing aborted force-remove intent: %w", err)
	}

	return nil
}
