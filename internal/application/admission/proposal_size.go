package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
)

// Leave room for the predicted index appended by the runner, the Raft
// entry and append message, and the gRPC request's protobuf envelope.
const maxRaftProposalBytes = transport.GRPCMaxMsgSize - 1024

// validateProposalSize runs after coverage bits are assigned but before Raft
// submission. The limit is passed explicitly so callers can use the transport
// ceiling minus framing overhead and tests can exercise its boundary without allocating a large body.
func validateProposalSize(size, limit int) error {
	if size > limit {
		return &domain.ErrProposalTooLarge{Size: size, Limit: limit}
	}

	return nil
}
