package events

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
)

const EventVersion = "v3"

// LogToEvent converts a committed global log entry into a domain event.
func LogToEvent(log *commonpb.Log, redactor *sensitive.Service) *eventspb.Event {
	event := &eventspb.Event{
		LogSequence: log.GetSequence(),
		Log:         log,
		App:         EventApp,
		Version:     EventVersion,
	}

	event.Type = logEventType(log)
	switch p := log.GetPayload().GetType().(type) {
	case *commonpb.LogPayload_CreateLedger:
		// Mirror credentials can occur in created-ledger logs. Other emitted
		// log variants have no credential-bearing configuration fields.
		event.Log = sensitive.RedactWith(redactor, log)
		event.Ledger = p.CreateLedger.GetName()
		event.Date = p.CreateLedger.GetCreatedAt()
	case *commonpb.LogPayload_DeleteLedger:
		event.Ledger = p.DeleteLedger.GetName()
		event.Date = p.DeleteLedger.GetDeletedAt()
	case *commonpb.LogPayload_Apply:
		event.Ledger = p.Apply.GetLedgerName()
		event.Date = p.Apply.GetLog().GetDate()
	}

	return event
}

// SerializeEvent serializes an event in the specified format.
func SerializeEvent(event *eventspb.Event, format Format) ([]byte, error) {
	switch format {
	case FormatJSON:
		data, err := json.Marshal(event)
		if err != nil {
			return nil, fmt.Errorf("marshaling event to JSON: %w", err)
		}

		return data, nil
	case FormatProto:
		data, err := event.MarshalVT()
		if err != nil {
			return nil, fmt.Errorf("marshaling event to protobuf: %w", err)
		}

		return data, nil
	default:
		return nil, fmt.Errorf("unsupported event format: %s", format)
	}
}
