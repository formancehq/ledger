package ctrl

import (
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// historicalCursor projects each result without changing the stored record or
// the cursor's ownership of its read snapshot.
type historicalCursor[T, U any] struct {
	inner   cursor.Cursor[T]
	project func(T) (U, error)
}

func (c *historicalCursor[T, U]) Next() (U, error) {
	value, err := c.inner.Next()
	if err != nil {
		var zero U

		return zero, err
	}

	return c.project(value)
}

func (c *historicalCursor[T, U]) Close() error { return c.inner.Close() }

func projectHistoricalLog(redactor *sensitive.Service, log *commonpb.Log) (*commonpb.Log, error) {
	if log == nil {
		return nil, nil
	}

	return sensitive.RedactWith(redactor, log), nil
}
