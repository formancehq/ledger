package ctrl

import (
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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

func projectHistoricalLog(redactor *sensitive.Service, log *commonpb.Log) (*commonpb.Log, error) {
	if log == nil {
		return nil, nil
	}

	return sensitive.RedactWith(redactor, log), nil
}

func projectHistoricalAudit(redactor *sensitive.Service, entry *auditpb.AuditEntry) (*auditpb.AuditEntry, error) {
	return sensitive.RedactAuditEntry(redactor, entry), nil
}
