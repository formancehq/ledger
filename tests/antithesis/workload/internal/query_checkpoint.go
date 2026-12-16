package internal

import (
	"strconv"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// CommittedCheckpointID identifies a checkpoint created by an Apply whose
// replica could not serve it. An unrelated precondition does not establish
// ownership of a checkpoint.
func CommittedCheckpointID(err error) (uint64, bool) {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		return 0, false
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.GetDomain() != "ledger" || info.GetReason() != domain.ErrReasonCheckpointCommittedNotReady {
			continue
		}
		id, err := strconv.ParseUint(info.GetMetadata()["checkpointId"], 10, 64)
		if err == nil && id != 0 {
			return id, true
		}
	}

	return 0, false
}
