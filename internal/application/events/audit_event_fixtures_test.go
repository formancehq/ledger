package events

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func testAuditEvents(logEvents ...*eventspb.Event) []*eventspb.AuditEvent {
	events := make([]*eventspb.AuditEvent, 0, len(logEvents))
	for _, event := range logEvents {
		message := &eventspb.AuditEvent{
			App:     EventApp,
			Version: AuditEventVersion,
			Audit:   &auditpb.AuditEntryView{Sequence: event.GetLogSequence(), Timestamp: event.GetDate()},
			Logs:    []*commonpb.Log{},
		}
		if log := event.GetLog(); log != nil {
			message.Logs = append(message.Logs, log)
		}
		events = append(events, message)
	}

	return events
}

func appendTestAuditLogs(t *testing.T, batch *dal.WriteSession, logs []*commonpb.Log) error {
	t.Helper()
	require.NoError(t, state.AppendLogs(batch, logs))
	for _, log := range logs {
		sequence := log.GetSequence()
		date := log.GetPayload().GetApply().GetLog().GetDate()
		if date == nil {
			date = &commonpb.Timestamp{}
		}
		record := &auditpb.AuditRecord{
			Entry: &auditpb.AuditEntry{Sequence: sequence, Timestamp: date, Outcome: &auditpb.AuditEntry_Success{
				Success: &auditpb.AuditSuccess{MinLogSequence: sequence, MaxLogSequence: sequence},
			}},
			Effects: &auditpb.AuditEffects{Logs: []*commonpb.Log{log.WithCoordinates(0, nil)}},
		}
		record.EffectsHash = record.GetEffects().Digest()
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(sequence).Build()
		if err := batch.SetProtoDeterministic(key, record); err != nil {
			return err
		}
	}

	return nil
}
