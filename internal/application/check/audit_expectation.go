package check

import (
	"context"
	"errors"
	"io"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// auditExpectedLogs looks up live log positions in the ordered stream of
// audit-derived logs. It retains one row so a missing live row does not shift
// subsequent comparisons, and a repeated position uses the same expectation.
type auditExpectedLogs struct {
	source    cursor.Cursor[*commonpb.Log]
	current   *commonpb.Log
	exhausted bool
}

// find takes nondecreasing sequences from the live store's physical log keys.
// It returns nil when a position has no chain-verified expectation. The caller
// still owns gap reporting and the fallback to the stored log.
func (l *auditExpectedLogs) find(ctx context.Context, sequence uint64) (*commonpb.Log, error) {
	for !l.exhausted && (l.current == nil || l.current.GetSequence() < sequence) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		next, err := l.source.Next()
		if errors.Is(err, io.EOF) {
			l.current, l.exhausted = nil, true

			break
		}
		if err != nil {
			return nil, err
		}
		l.current = next
	}
	if l.current != nil && l.current.GetSequence() == sequence {
		return l.current, nil
	}

	return nil, nil
}
