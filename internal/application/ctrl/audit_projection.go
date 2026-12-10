package ctrl

import (
	"context"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func fillAuditIndexStatus(reader dal.PebbleGetter, entry *servicepb.IndexEntry) (bool, error) {
	field, ok := readstore.AuditFieldStorageKey(entry.GetIndex().GetId().GetAudit())
	if !ok {
		return false, nil
	}
	state, err := readstore.ReadAuditFieldState(reader, field)
	if err != nil {
		return true, err
	}
	entry.PendingVersion = 1
	if state.CreatedAt == entry.GetIndex().GetCreatedAt().GetData() {
		entry.Cursor = state.Sequence
		if state.AppliedIndex != 0 {
			entry.CurrentVersion = 1
			entry.PendingVersion = 0
		}
	}

	return true, nil
}

func (ctrl *DefaultController) openRegisteredAuditProjection(ctx context.Context, main dal.PebbleGetter, rs *readstore.Store, filter *commonpb.QueryFilter, horizon uint64) (*pebble.Snapshot, error) {
	required, err := query.AuditIndexRequirements(filter, query.NewPebbleIndexReader(ctrl.attrs.Index, main))
	if err != nil {
		return nil, err
	}

	for {
		disabled, building, generation := rs.AuditProjectionStateWithGeneration()
		if disabled {
			return nil, &domain.BusinessError{Err: domain.ErrAuditDisabled}
		}
		if building {
			return nil, &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: "audit"}}
		}
		snapshot := rs.NewSnapshot()
		covered, err := readstore.CheckAuditFieldRequirements(snapshot, required, horizon)
		_, _, currentGeneration := rs.AuditProjectionStateWithGeneration()
		if covered && err == nil && currentGeneration == generation {
			return snapshot, nil
		}
		_ = snapshot.Close()
		if err == nil && !rs.Frozen() {
			err = rs.WaitForAuditFields(ctx, required, horizon)
			if err == nil {
				continue
			}
		}
		if field, ok := errors.AsType[*readstore.AuditFieldBuilding](err); ok {
			return nil, &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: field.Index()}}
		}
		switch {
		case errors.Is(err, readstore.ErrAuditProjectionUnavailable):
			return nil, &domain.BusinessError{Err: domain.ErrAuditDisabled}
		case err == nil, errors.Is(err, readstore.ErrAuditProjectionFailed):
			return nil, &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: "audit"}}
		default:
			return nil, fmt.Errorf("aligning audit indexes at Raft index %d: %w", horizon, err)
		}
	}
}
