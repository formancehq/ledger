package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"google.golang.org/grpc/metadata"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
)

// setupQueryCheckpoints establishes the checkpoint timeline the model starts
// from. Every model run starts on a fresh cluster, so the registry must be
// empty: the oracle starts with no checkpoint and allocates from ID 1. Setup
// still resets the schedule, since a firing would write outside the model's
// Apply stream.
func setupQueryCheckpoints(ctx context.Context, node *internal.PerNodeConn, c *Checker) bool {
	bucket := node.Bucket
	ctx = metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")
	scheduleLog, err := applyCheckpointSetup(ctx, bucket, &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpointSchedule{DeleteQueryCheckpointSchedule: &servicepb.DeleteQueryCheckpointScheduleRequest{}}})
	if err != nil {
		return checkpointSetupFailure(err)
	}
	if scheduleLog.GetPayload().GetDeleteQueryCheckpointSchedule() == nil {
		return checkpointSetupFailure(errors.New("checkpoint schedule reset returned the wrong log"))
	}

	listed, err := readCheckpointRegistry(ctx, node)
	if err != nil {
		return checkpointSetupFailure(err)
	}
	if len(listed.GetCheckpoints()) != 0 {
		return checkpointSetupFailure(fmt.Errorf("checkpoint registry holds %d checkpoints before the model's first write", len(listed.GetCheckpoints())))
	}
	// The schedule reset is setup's last write.
	c.setupMaxSeq = scheduleLog.GetSequence()

	return true
}

func applyCheckpointSetup(ctx context.Context, bucket servicepb.BucketServiceClient, request *servicepb.Request) (*commonpb.Log, error) {
	response, err := applyModelRequest(ctx, bucket, applyRequest(oracle.Bulk{Requests: []*servicepb.Request{request}}))
	if err != nil {
		return nil, err
	}
	logs := response.GetLogs()
	if len(logs) != 1 || logs[0].GetSequence() == 0 {
		return nil, errors.New("checkpoint setup returned no committed log")
	}

	return logs[0], nil
}

func checkpointSetupFailure(err error) bool {
	if internal.IsTransient(err) || isShutdownError(err) {
		return false
	}
	assert.Unreachable("singleton_driver_model: checkpoint setup failed", internal.Details{"error": err.Error()})

	return false
}
