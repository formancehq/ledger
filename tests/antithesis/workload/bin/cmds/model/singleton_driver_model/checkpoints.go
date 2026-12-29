package main

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// The model template owns its cluster's checkpoint timeline. This must match
// the server's query-checkpoint-limit configuration (10 by default).
const defaultModelCheckpointLimit = 10

// A 100-year interval exercises configuration without introducing scheduler
// writes outside the model driver's observed Apply stream during a test run.
var modelCheckpointCrons = []string{"@every 876000h", "@every 900000h", "@every 950000h"}

// generateCheckpointBulk emits one checkpoint lifecycle request. Ordinary
// workers continue writing while the checkpoint Apply is in flight.
func generateCheckpointBulk(src *generation.Source, state oracle.GlobalState) oracle.Bulk {
	ids := state.QueryCheckpointIDs()
	var req *servicepb.Request
	switch generation.Choice(src, []uint8{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}) {
	case 0:
		req = &servicepb.Request{Type: &servicepb.Request_SetQueryCheckpointSchedule{SetQueryCheckpointSchedule: &servicepb.SetQueryCheckpointScheduleRequest{Cron: generation.Choice(src, modelCheckpointCrons)}}}
	case 1:
		req = &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpointSchedule{DeleteQueryCheckpointSchedule: &servicepb.DeleteQueryCheckpointScheduleRequest{}}}
	case 2:
		req = &servicepb.Request{Type: &servicepb.Request_SetQueryCheckpointSchedule{SetQueryCheckpointSchedule: &servicepb.SetQueryCheckpointScheduleRequest{Cron: "invalid checkpoint cron"}}}
	case 3:
		req = &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{}}}
	case 4:
		req = &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{CheckpointId: state.NextQueryCheckpointID()}}}
	case 5, 6:
		if len(ids) > 0 {
			req = &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{CheckpointId: generation.Choice(src, ids)}}}
		}
	}
	if req == nil {
		req = &servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}}
	}

	return oracle.Bulk{Requests: []*servicepb.Request{req}}
}

// mixCheckpointBulk places the checkpoint requests among an ordinary bulk's
// orders. A creation lands last four times in five, the only place admission
// accepts it; anywhere else, or doubled, the whole bulk must be refused.
func mixCheckpointBulk(src *generation.Source, checkpoint, ordinary oracle.Bulk) oracle.Bulk {
	reqs := slices.Clone(ordinary.Requests)
	place := func(req *servicepb.Request) {
		at := len(reqs)
		if req.GetCreateQueryCheckpoint() == nil || !percentChance(src, 80) {
			at = src.Intn(len(reqs) + 1)
		}
		reqs = slices.Insert(reqs, at, req)
	}
	for _, req := range checkpoint.Requests {
		place(req)
	}
	if oneIn(src, 10) {
		place(&servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}})
	}

	return oracle.Bulk{Requests: reqs}
}

// checkpointOrdersMatch checks the independent lifecycle prediction against
// the actual global log payloads. No snapshots are published on disagreement.
func checkpointOrdersMatch(bulk oracle.Bulk, orders []oracle.OrderResult, logs []*commonpb.Log) bool {
	for i, req := range bulk.Requests {
		if req.GetCreateQueryCheckpoint() == nil && req.GetDeleteQueryCheckpoint() == nil && req.GetSetQueryCheckpointSchedule() == nil && req.GetDeleteQueryCheckpointSchedule() == nil {
			continue
		}
		if i >= len(orders) || i >= len(logs) || logs[i].GetSequence() == 0 {
			return false
		}
		payload := logs[i].GetPayload()
		switch {
		case req.GetCreateQueryCheckpoint() != nil:
			cp := payload.GetCreatedQueryCheckpoint()
			if cp == nil || cp.GetCheckpointId() != orders[i].CheckpointID || cp.GetMaxSequence() != logs[i].GetSequence()-1 ||
				cp.GetAppliedIndex() == 0 || cp.GetCreatedAt() == nil {
				return false
			}
		case req.GetDeleteQueryCheckpoint() != nil:
			cp := payload.GetDeletedQueryCheckpoint()
			if cp == nil || cp.GetCheckpointId() != orders[i].CheckpointID {
				return false
			}
		case req.GetSetQueryCheckpointSchedule() != nil:
			schedule := payload.GetSetQueryCheckpointSchedule()
			if schedule == nil || schedule.GetCron() != req.GetSetQueryCheckpointSchedule().GetCron() {
				return false
			}
		case req.GetDeleteQueryCheckpointSchedule() != nil:
			if payload.GetDeleteQueryCheckpointSchedule() == nil {
				return false
			}
		}
	}

	return true
}

// recordCheckpoints runs only after a validated commit advances modelState:
// it teaches the oracle each created checkpoint's max_sequence and credits the
// lifecycle coverage. The oracle froze the checkpoint's state when it applied
// the creation. Caller holds c.mu.
func (c *Checker) recordCheckpoints(logs []*commonpb.Log) {
	for _, log := range logs {
		payload := log.GetPayload()
		switch {
		case payload.GetCreatedQueryCheckpoint() != nil:
			cp := payload.GetCreatedQueryCheckpoint()
			c.modelState.LearnQueryCheckpointSequence(cp.GetCheckpointId(), cp.GetMaxSequence())
			noteCheckpointCoverage(checkpointCreateCoverage)
			if len(logs) > 1 {
				noteCheckpointCoverage(checkpointMixedCreateCoverage)
			}
		case payload.GetDeletedQueryCheckpoint() != nil:
			noteCheckpointCoverage(checkpointDeleteCoverage)
		case payload.GetSetQueryCheckpointSchedule() != nil:
			noteCheckpointCoverage(checkpointScheduleSetCoverage)
		case payload.GetDeleteQueryCheckpointSchedule() != nil:
			noteCheckpointCoverage(checkpointScheduleDeleteCoverage)
		}
	}
}
