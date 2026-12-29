package main

import (
	"context"
	"slices"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// runCheckpointRead reads the checkpoint registry or schedule from one pinned
// node. Reads of a checkpoint's contents go through each read surface's own
// runner, which draws the checkpoint like any other input. Bound a read on a
// down replica so it cannot indefinitely hold the model's ordered drain gate.
func runCheckpointRead(src *generation.Source, ctx context.Context, node *internal.PerNodeConn, c *Checker) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c.mu.Lock()
	if c.paused {
		c.mu.Unlock()

		return
	}
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")
	if oneIn(src, 2) {
		runCheckpointListRead(readCtx, node, c)

		return
	}

	runCheckpointScheduleRead(readCtx, node, c)
}

// runPredictedCheckpointRead targets the ID assigned by the matching in-flight
// create. NotFound is valid before commit; success must expose the exact model
// state the create froze in a legal serialization.
func runPredictedCheckpointRead(ctx context.Context, bucket servicepb.BucketServiceClient, c *Checker, checkpointID uint64, start <-chan struct{}, registered chan<- struct{}) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	close(registered)
	defer c.finishRead(readID)

	select {
	case <-ctx.Done():
		return
	case <-start:
	}

	ledgerNames := c.liveLedgerNamesSnapshot()
	if len(ledgerNames) == 0 {
		return
	}
	ledger := ledgerNames[0]
	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")
	info, err := bucket.GetLedger(readCtx, &servicepb.GetLedgerRequest{
		Ledger: ledger,
		Read:   &commonpb.ReadOptions{CheckpointId: checkpointID},
	})
	at := readAt{maxTicket: c.ticketSeq.Load(), checkpoint: checkpointID}
	if err != nil {
		if internal.IsTransient(err) || isShutdownError(err) || c.checkpointAbsent(at, err) {
			return
		}
		if status.Code(err) == codes.NotFound {
			c.validateLedgerNotFound(at, ledger, "GetLedger")

			return
		}
		assert.Unreachable("singleton_driver_model: predicted checkpoint read returned unexpected error", internal.Details{"checkpoint": checkpointID, "error": err.Error()})

		return
	}

	c.validateLedgerRead(at, ledger, info)
}

func runCheckpointListRead(ctx context.Context, node *internal.PerNodeConn, c *Checker) {
	c.mu.Lock()
	state := c.modelState
	c.mu.Unlock()
	responseFrontier := c.beginResponseFrontier()
	response, err := readCheckpointRegistry(ctx, node)
	maxTicket := responseFrontier()
	if err != nil {
		if internal.IsTransient(err) || isShutdownError(err) {
			return
		}
		assert.Unreachable("singleton_driver_model: checkpoint list returned unexpected error", internal.Details{"error": err.Error()})

		return
	}
	ids := make([]uint64, 0, len(response.GetCheckpoints()))
	for _, checkpoint := range response.GetCheckpoints() {
		ids = append(ids, checkpoint.GetCheckpointId())
		if sequence, known := state.QueryCheckpointMaxSequence(checkpoint.GetCheckpointId()); known && checkpoint.GetMaxSequence() != sequence {
			assert.Unreachable("singleton_driver_model: checkpoint list sequence outside captured model", internal.Details{"checkpoint": checkpoint.GetCheckpointId(), "expected": sequence, "actual": checkpoint.GetMaxSequence()})

			return
		}
	}
	slices.Sort(ids)
	if !c.matchesModel(maxTicket, "CHECKPOINTLIST", func(base oracle.GlobalState) bool { return slices.Equal(ids, base.QueryCheckpointIDs()) }) {
		assert.Unreachable("singleton_driver_model: checkpoint list outside model", internal.Details{"ids": ids, "nodeID": node.NodeID, "address": node.Addr})

		return
	}
	noteCheckpointCoverage(checkpointListCoverage)
}

func runCheckpointScheduleRead(ctx context.Context, node *internal.PerNodeConn, c *Checker) {
	responseFrontier := c.beginResponseFrontier()
	response, err := readCheckpointSchedule(ctx, node)
	maxTicket := responseFrontier()
	if err != nil {
		if internal.IsTransient(err) || isShutdownError(err) {
			return
		}
		assert.Unreachable("singleton_driver_model: checkpoint schedule returned unexpected error", internal.Details{"error": err.Error()})

		return
	}
	if !c.matchesModel(maxTicket, "CHECKPOINTSCHEDULE", func(base oracle.GlobalState) bool { return response.GetCron() == base.QueryCheckpointSchedule() }) {
		assert.Unreachable("singleton_driver_model: checkpoint schedule outside model", internal.Details{"cron": response.GetCron(), "nodeID": node.NodeID, "address": node.Addr})

		return
	}
	noteCheckpointCoverage(checkpointScheduleReadCoverage)
}
