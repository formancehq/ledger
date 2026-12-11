package plan

import (
	"context"
	"fmt"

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

// ScanIncarnationsMatchingEphemeralType reads account lifetimes from one Pebble
// snapshot. Admission uses this outside apply, before building coverage for a
// NORMAL-to-EPHEMERAL type change. The caller must validate this observation
// against the apply predecessor before mutation.
func (p *Builder) ScanIncarnationsMatchingEphemeralType(ledger string, accountType *commonpb.AccountType) ([]ReclassificationAccount, error) {
	reader, err := p.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("opening reclassification snapshot: %w", err)
	}
	defer func() { _ = reader.Close() }()

	return p.ScanIncarnationsMatchingEphemeralTypeAt(context.Background(), reader, ledger, accountType)
}

// ScanIncarnationsMatchingEphemeralTypeAt allows several type changes in one
// proposal to share a single admission snapshot.
func (p *Builder) ScanIncarnationsMatchingEphemeralTypeAt(ctx context.Context, reader dal.PebbleReader, ledger string, accountType *commonpb.AccountType) ([]ReclassificationAccount, error) {
	var accounts []ReclassificationAccount
	err := attributes.ScanIncarnationsMatchingEphemeralType(ctx, reader, ledger, accountType, func(key domain.AccountKey, row *commonpb.AccountIncarnation) error {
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
