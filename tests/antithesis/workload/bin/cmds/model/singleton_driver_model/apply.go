package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
)

type checkpointReplayFailure struct {
	id  uint64
	err error
}

func (e *checkpointReplayFailure) Error() string {
	return fmt.Sprintf("recovering the logs of committed checkpoint %d: %v", e.id, e.err)
}

func (e *checkpointReplayFailure) Unwrap() error { return e.err }

// applyModelRequest retains the key and request body across transport retries
// and when Apply reports committed checkpoint work without the original logs.
func applyModelRequest(ctx context.Context, client servicepb.BucketServiceClient, req *servicepb.ApplyRequest) (*servicepb.ApplyResponse, error) {
	var committedID uint64
	for {
		resp, err := client.Apply(ctx, req)
		if err == nil {
			if committedID != 0 {
				id, _, found := actions.GetCreatedQueryCheckpoint(resp)
				if !found || id != committedID {
					return nil, &checkpointReplayFailure{id: committedID, err: fmt.Errorf("replay returned checkpoint ID %d", id)}
				}
			}

			return resp, nil
		}
		if id, committed := internal.CommittedCheckpointID(err); committed && committedID == 0 {
			batch := req.GetUnsigned()
			requests := batch.GetRequests()
			if batch.GetIdempotencyKey() == "" || len(requests) == 0 || requests[len(requests)-1].GetCreateQueryCheckpoint() == nil {
				return nil, &checkpointReplayFailure{id: id, err: errors.New("the original request has no keyed checkpoint creation")}
			}
			committedID = id
			if ctx.Err() == nil {
				continue
			}
		}
		if ctx.Err() != nil {
			if committedID != 0 {
				return nil, &checkpointReplayFailure{id: committedID, err: ctx.Err()}
			}

			return resp, err
		}
		if !internal.IsTransient(err) && !internal.IsCanceled(err) {
			if committedID != 0 {
				return nil, &checkpointReplayFailure{id: committedID, err: err}
			}

			return resp, err
		}

		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}
}
