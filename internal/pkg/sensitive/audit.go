package sensitive

import (
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// RedactAuditEntry returns a detached public view, including the contents of
// serialized orders and signed payloads that descriptor traversal cannot see.
func RedactAuditEntry(redactor *Service, entry *auditpb.AuditEntry) *auditpb.AuditEntry {
	if entry == nil {
		return nil
	}
	projected := RedactWith(redactor, entry)
	for _, item := range projected.GetItems() {
		if len(item.GetSerializedOrder()) == 0 {
			continue
		}
		order := &raftcmdpb.Order{}
		if err := proto.Unmarshal(item.GetSerializedOrder(), order); err != nil {
			item.SerializedOrder = nil

			continue
		}
		redacted := RedactWith(redactor, order)
		if proto.Equal(order, redacted) {
			continue
		}
		encoded, err := proto.Marshal(redacted)
		if err != nil {
			item.SerializedOrder = nil

			continue
		}
		item.SerializedOrder = encoded
	}
	if signature := projected.GetSignature(); signature != nil && len(signature.GetPayload()) > 0 {
		batch := &servicepb.ApplyBatch{}
		if err := proto.Unmarshal(signature.GetPayload(), batch); err != nil {
			signature.Payload = nil
			signature.Signature = nil

			return projected
		}
		redacted := RedactWith(redactor, batch)
		if !proto.Equal(batch, redacted) {
			encoded, err := proto.Marshal(redacted)
			if err != nil {
				signature.Payload = nil
				signature.Signature = nil

				return projected
			}
			signature.Payload = encoded
			signature.Signature = nil // The original signature covers the original payload.
		}
	}

	return projected
}
