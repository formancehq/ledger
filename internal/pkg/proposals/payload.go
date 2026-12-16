// Package proposals reads the current proposal payload without mutating its
// accepted intent.
package proposals

import "github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"

// BatchOrders returns execution orders from the current payload envelope.
func BatchOrders(p *raftcmdpb.Proposal) []*raftcmdpb.Order {
	return p.GetBatch().GetOrders()
}

func TechnicalUpdates(p *raftcmdpb.Proposal) []*raftcmdpb.TechnicalUpdate {
	return p.GetBatch().GetTechnicalUpdates()
}

// IntentCount counts operations, including an unaudited native policy control.
func IntentCount(p *raftcmdpb.Proposal) int {
	switch p.GetPayload().(type) {
	case *raftcmdpb.Proposal_SetClusterPolicy, *raftcmdpb.Proposal_CapabilityActivation:
		return 1
	}

	return len(BatchOrders(p))
}
