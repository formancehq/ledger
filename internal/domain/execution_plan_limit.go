package domain

import (
	"math"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func (e *ErrExecutionPlanTooLarge) ToProto() *raftcmdpb.ExecutionPlanLimit {
	return &raftcmdpb.ExecutionPlanLimit{Size: int64(e.Size), Limit: int64(e.Limit), Unit: e.Unit}
}

// ExecutionPlanLimitVerdict decodes a preflight limit carried across Raft.
// The values describe the preparing node's verdict and need no local settings.
func ExecutionPlanLimitVerdict(limit *raftcmdpb.ExecutionPlanLimit) Describable {
	if limit.GetLimit() <= 0 || limit.GetSize() <= limit.GetLimit() || limit.GetSize() > math.MaxInt {
		return &ErrInvalidExecutionPlan{Reason_: "invalid exceeded execution plan limit"}
	}

	return &ErrExecutionPlanTooLarge{Size: int(limit.GetSize()), Limit: int(limit.GetLimit()), Unit: limit.GetUnit()}
}
