package node

import (
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
	"github.com/formancehq/ledger/v3/internal/pkg/proposals"
	"github.com/formancehq/ledger/v3/internal/pkg/protowireutil"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// Reserve space for the Raft entry and message, the gRPC request envelope,
// and the predicted index appended after serialization.
const maxProposalWireBytes = transport.GRPCMaxMsgSize - 4096

var predictedIndexField = func() protowire.Number {
	fd := (&raftcmdpb.Proposal{}).ProtoReflect().Descriptor().Fields().ByName("predicted_index")
	if fd == nil {
		panic("invariant: Proposal has no predicted_index field")
	}

	return fd.Number()
}()

type Proposal struct {
	*futures.Future[any]

	commandID         uint64
	data              []byte
	drainMarker       bool
	releaseMarker     bool
	membershipBarrier bool
	// expectedTerm fences a drain preflight against a later leadership term.
	expectedTerm         uint64
	requiredCapabilities []capabilities.CapabilityID
	hasBusinessOrders    bool
	// activePolicyCapabilities carries the capability requested by an
	// activation control so the leader can validate membership evidence
	// before handing the bytes to Raft.
	activePolicyCapabilities []capabilities.CapabilityID
}

func newProposal(commandID uint64, data []byte, required []capabilities.CapabilityID) *Proposal {
	// Reserve the wire tag and fixed64 value before the index tracker is held.
	// SetPredictedIndex must only append into this buffer in its critical section.
	buffer := make([]byte, len(data), len(data)+protowire.SizeTag(predictedIndexField)+8)
	copy(buffer, data)

	return &Proposal{
		commandID:            commandID,
		data:                 buffer,
		requiredCapabilities: append([]capabilities.CapabilityID(nil), required...),
		Future:               futures.New[any](),
	}
}

// NewProposal serializes the prepared command and retains its explicit
// capability declarations for Raft admission. RC.7 business producers
// leave those declarations empty.
func NewProposal(commandID uint64, command *raftcmdpb.Proposal) (*Proposal, error) {
	selected := make([]capabilities.CapabilityID, len(command.GetRequiredCapabilities()))
	for i, id := range command.GetRequiredCapabilities() {
		selected[i] = capabilities.CapabilityID(id)
	}
	if size := command.SizeVT(); size > maxProposalWireBytes {
		return nil, &domain.ErrExecutionPlanTooLarge{Size: size, Limit: maxProposalWireBytes, Unit: "proposal bytes"}
	}
	data, err := command.MarshalVT()
	if err != nil {
		return nil, err
	}
	proposal := newProposal(commandID, data, selected)
	proposal.hasBusinessOrders = len(proposals.BatchOrders(command)) != 0
	if transition := command.GetCapabilityActivation(); transition != nil {
		proposal.activePolicyCapabilities = append(proposal.activePolicyCapabilities, capabilities.CapabilityID(transition.GetId()))
	}

	return proposal, nil
}

func (p *Proposal) HasBusinessOrders() bool {
	return p.hasBusinessOrders
}

// Data returns the serialized proposal data.
func (p *Proposal) Data() []byte {
	return append([]byte(nil), p.data...)
}

// SetPredictedIndex patches the predicted Raft index onto the already
// serialized proposal. NewProposal deliberately serializes with a zero index;
// callers can therefore perform the expensive payload serialization before
// acquiring the shared proposal lock and hold it only for this bounded append.
func (p *Proposal) SetPredictedIndex(index uint64) {
	if index == 0 {
		return
	}

	p.data = protowireutil.AppendFixed64(p.data, predictedIndexField, index)
}

// RequiredCapabilities returns the command's explicit declarations as
// typed IDs for the Raft admission checks.
func (p *Proposal) RequiredCapabilities() []capabilities.CapabilityID {
	return append([]capabilities.CapabilityID(nil), p.requiredCapabilities...)
}

// ActivePolicyCapabilities returns the capability requested by an
// activation control, if present.
func (p *Proposal) ActivePolicyCapabilities() []capabilities.CapabilityID {
	return append([]capabilities.CapabilityID(nil), p.activePolicyCapabilities...)
}
