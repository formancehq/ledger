package events

import "github.com/formancehq/ledger/v3/internal/proto/commonpb"

// Format specifies the serialization format for audit envelopes.
type Format string

const (
	FormatJSON  Format = "json"
	FormatProto Format = "protobuf"

	EventApp = "ledger"
)

func logEventType(log *commonpb.Log) commonpb.EventType {
	switch log.GetPayload().GetType().(type) {
	case *commonpb.LogPayload_CreateLedger:
		return commonpb.EventType_CREATED_LEDGER
	case *commonpb.LogPayload_DeleteLedger:
		return commonpb.EventType_DELETED_LEDGER
	case *commonpb.LogPayload_Apply:
		switch log.GetPayload().GetApply().GetLog().GetData().GetPayload().(type) {
		case *commonpb.LedgerLogPayload_CreatedTransaction:
			return commonpb.EventType_COMMITTED_TRANSACTION
		case *commonpb.LedgerLogPayload_RevertedTransaction:
			return commonpb.EventType_REVERTED_TRANSACTION
		case *commonpb.LedgerLogPayload_SavedMetadata:
			return commonpb.EventType_SAVED_METADATA
		case *commonpb.LedgerLogPayload_AccountMetadataUpdated:
			return commonpb.EventType_ACCOUNT_METADATA_UPDATED
		case *commonpb.LedgerLogPayload_DeletedMetadata:
			return commonpb.EventType_DELETED_METADATA
		case *commonpb.LedgerLogPayload_SetMetadataFieldType:
			// Schema operations — no dedicated event type, use unspecified
		case *commonpb.LedgerLogPayload_RemovedMetadataFieldType:
			// Schema operations — no dedicated event type, use unspecified
		case *commonpb.LedgerLogPayload_OrderSkipped:
			return commonpb.EventType_SKIPPED_ORDER
		}
	}

	return commonpb.EventType_EVENT_TYPE_UNSPECIFIED
}
