package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/cronschedule"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// CronParser accepts both the standard 5-field format (minute-level) and the
// extended 6-field format with an optional leading seconds field.
// It is exported so the QueryCheckpointScheduler can reuse the same parser.
var CronParser = cronschedule.Parser

// NonPositiveCronInterval reports @every durations that cron accepts but
// silently rounds up to one second. Call it after CronParser.Parse succeeds so
// malformed time zones and expressions retain their existing error path. Keep
// this runtime/admission check out of Raft apply so already committed schedules
// retain their apply semantics.
func NonPositiveCronInterval(expression string) bool {
	return cronschedule.NonPositiveInterval(expression)
}

// processSetQueryCheckpointSchedule handles the SetQueryCheckpointSchedule order.
// It validates the cron expression; the schedule-set signal is derived
// from the produced log by deriveSignals.
func processSetQueryCheckpointSchedule(order *raftcmdpb.SetQueryCheckpointScheduleOrder, _ *Context) (*commonpb.LogPayload, domain.Describable) {
	if _, err := CronParser.Parse(order.GetCron()); err != nil {
		return nil, &domain.ErrInvalidCronExpression{
			Expression: order.GetCron(),
			Details:    err.Error(),
		}
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_SetQueryCheckpointSchedule{
			SetQueryCheckpointSchedule: &commonpb.SetQueryCheckpointScheduleLog{
				Cron: order.GetCron(),
			},
		},
	}, nil
}

// processDeleteQueryCheckpointSchedule handles the DeleteQueryCheckpointSchedule order.
// The framework derives the schedule-deleted signal from the log.
func processDeleteQueryCheckpointSchedule(_ *Context) (*commonpb.LogPayload, domain.Describable) {
	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_DeleteQueryCheckpointSchedule{
			DeleteQueryCheckpointSchedule: &commonpb.DeletedQueryCheckpointScheduleLog{},
		},
	}, nil
}
