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

func (a *auditVerification) equalLog(ctx context.Context, sequence uint64, stored storedAuditLog, expected *commonpb.Log) (_ bool, retErr error) {
	if expectedRevoke := expected.GetPayload().GetRevokeSigningKey(); expectedRevoke != nil {
		descendants := stored.descendants()
		if stored.fragmented != nil {
			fragments, err := stored.openFragments(ctx, sequence)
			if err != nil {
				return false, err
			}
			descendants.fragments = fragments
			defer func() { retErr = errors.Join(retErr, fragments.Close()) }()
		}
		match := true
		var readErr error
		compareNext := func(id string) {
			if readErr != nil {
				return
			}
			var got storedDescendant
			var found bool
			got, found, readErr = descendants.next()
			match = match && found && got.equal(id)
		}

		var split bool
		if a.result != nil {
			var err error
			split, err = a.result.VisitSigningCascade(ctx, sequence, compareNext)
			if err != nil {
				return false, err
			}
		}
		if split || stored.cascadeWire != nil || stored.fragmented != nil {
			if !split {
				for _, id := range expectedRevoke.GetCascadedKeyIds() {
					compareNext(id)
				}
			}
			if readErr != nil {
				return false, readErr
			}
			_, trailing, err := descendants.next()
			if err != nil {
				return false, err
			}
			if trailing && stored.fragmented != nil {
				// A count mismatch with the audit is a finding, but a broken
				// physical suffix is still a storage error. Validate it fully.
				for {
					_, found, err := descendants.next()
					if err != nil {
						return false, err
					}
					if !found {
						break
					}
				}
			}
			storedRevoke := stored.log.GetPayload().GetRevokeSigningKey()
			if !match || trailing || storedRevoke == nil {
				return false, nil
			}
			// The scan owns both logs. Compare their remaining fields, then
			// restore any in-memory descendants for subsequent consumers.
			ids, expectedIDs := storedRevoke.GetCascadedKeyIds(), expectedRevoke.GetCascadedKeyIds()
			storedRevoke.CascadedKeyIds = nil
			expectedRevoke.CascadedKeyIds = nil
			defer func() {
				storedRevoke.CascadedKeyIds = ids
				expectedRevoke.CascadedKeyIds = expectedIDs
			}()
		}
	} else if err := stored.verifyFragmentStructure(ctx, sequence); err != nil {
		return false, err
	}

	// Healthy rows usually need no copies just for normalization.
	return stored.log.EqualVT(expected) ||
		auditComparableLog(stored.log, sequence).EqualVT(auditComparableLog(expected, sequence)), nil
}
