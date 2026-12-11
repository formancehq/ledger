package plan

import (
	"context"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ReclassificationAccount is an existing NORMAL account lifetime selected by
// an EPHEMERAL account type. BirthSequence binds the observation to the
// lifetime, so a later delete and rebirth cannot reuse this scan result.
type ReclassificationAccount struct {
	Key             domain.AccountKey
	BirthSequence   uint64
	LiveVolumeCount uint64
}

// ScanAccountTypeReclassification enumerates affected incarnations from
// the predecessor snapshot, bounded by the plan limit. The caller must
// validate that snapshot's horizon before any candidate is applied.
func (p *Builder) ScanAccountTypeReclassification(ctx context.Context, reader dal.PebbleReader, ledger string, accountType *commonpb.AccountType, include func(string) bool) ([]ReclassificationAccount, error) {
	var accounts []ReclassificationAccount
	err := attributes.ScanAccountTypeReclassification(ctx, reader, ledger, accountType, include, func(key domain.AccountKey, row *commonpb.AccountIncarnation) error {
		accounts = append(accounts, ReclassificationAccount{
			Key: key, BirthSequence: row.GetBirthSequence(), LiveVolumeCount: row.GetLiveVolumeCount(),
		})
		if p.maxPlanSize > 0 && len(accounts) > p.maxPlanSize {
			return &domain.ErrExecutionPlanTooLarge{Size: len(accounts), Limit: p.maxPlanSize}
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return accounts, nil
}
