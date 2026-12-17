package events

import (
	"fmt"
	"slices"

	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
)

const AuditEventVersion = "1"

// matchesAuditEvent applies the sink's type filter at the proposal boundary.
// A match authorizes delivery of the entire entry and its ordered logs.
func matchesAuditEvent(types map[commonpb.EventType]struct{}, logs []*commonpb.Log) bool {
	if len(types) == 0 {
		return true
	}

	return slices.ContainsFunc(logs, func(log *commonpb.Log) bool {
		kind := logEventType(log)
		if kind == commonpb.EventType_EVENT_TYPE_UNSPECIFIED {
			return false
		}

		_, ok := types[kind]

		return ok
	})
}

func projectAuditEvent(redactor *sensitive.Service, record *auditpb.AuditRecord, items []*auditpb.AuditItem) *eventspb.AuditEvent {
	// Copy the header before adding the separately stored audit items. The
	// projection then clones and redacts both the header and its items.
	header := record.GetEntry().CloneVT()
	header.Items = items
	sourceLogs := record.GetEffects().GetLogs()
	logs := make([]*commonpb.Log, len(sourceLogs))
	for i, log := range sourceLogs {
		logs[i] = sensitive.RedactWith(redactor, log)
	}

	return &eventspb.AuditEvent{
		App:     EventApp,
		Version: AuditEventVersion,
		Audit:   sensitive.RedactAuditEntry(redactor, header),
		Logs:    logs,
	}
}

func serializeAuditEvent(event *eventspb.AuditEvent, format Format) ([]byte, error) {
	switch format {
	case FormatJSON:
		// Encode logs through their public JSON representation, including an
		// empty array for audited outcomes that produce no committed logs.
		logs := event.GetLogs()
		if logs == nil {
			logs = []*commonpb.Log{}
		}

		return json.Marshal(struct {
			App     string              `json:"app"`
			Version string              `json:"version"`
			Audit   *auditpb.AuditEntry `json:"audit"`
			Logs    []*commonpb.Log     `json:"logs"`
		}{event.GetApp(), event.GetVersion(), event.GetAudit(), logs})
	case FormatProto:
		return event.MarshalVT()
	default:
		return nil, fmt.Errorf("unsupported event format: %s", format)
	}
}
