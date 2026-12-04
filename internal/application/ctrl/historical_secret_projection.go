package ctrl

import (
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/pkg/publicconfig"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// historicalCursor projects each result without changing the stored record or
// the cursor's ownership of its read snapshot.
type historicalCursor[T any] struct {
	inner   cursor.Cursor[T]
	project func(T) (T, error)
}

func (c *historicalCursor[T]) Next() (T, error) {
	value, err := c.inner.Next()
	if err != nil {
		var zero T

		return zero, err
	}

	return c.project(value)
}

func (c *historicalCursor[T]) Close() error { return c.inner.Close() }

func projectHistoricalLog(redactor *publicconfig.Service, log *commonpb.Log) (*commonpb.Log, error) {
	if log == nil {
		return nil, nil
	}

	return publicconfig.Redact(redactor, log), nil
}

func projectHistoricalAudit(redactor *publicconfig.Service, entry *auditpb.AuditEntry) (*auditpb.AuditEntry, error) {
	if entry == nil {
		return nil, nil
	}
	projected := publicconfig.Redact(redactor, entry)
	for _, item := range projected.GetItems() {
		if len(item.GetSerializedOrder()) == 0 {
			continue
		}
		order := &raftcmdpb.Order{}
		if err := proto.Unmarshal(item.GetSerializedOrder(), order); err != nil {
			item.SerializedOrder = nil

			continue
		}
		redacted := publicconfig.Redact(redactor, order)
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

			return projected, nil
		}
		redacted := publicconfig.Redact(redactor, batch)
		if !proto.Equal(batch, redacted) {
			encoded, err := proto.Marshal(redacted)
			if err != nil {
				signature.Payload = nil
				signature.Signature = nil

				return projected, nil
			}
			signature.Payload = encoded
			signature.Signature = nil // The original signature covers the original payload.
		}
	}

	return projected, nil
}
