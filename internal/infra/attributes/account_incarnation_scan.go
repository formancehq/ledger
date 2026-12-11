package attributes

import (
	"context"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AccountTypeRemovalScan selects addresses whose current winning type can
// lose to an EPHEMERAL fallback. The final chart can still retain another
// winning NORMAL type, so apply rechecks the effective type before mutation.
func AccountTypeRemovalScan(types map[string]*commonpb.AccountType, name string) (*commonpb.AccountType, func(string) bool) {
	removed := types[name]
	if removed == nil || removed.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
		return nil, nil
	}
	compiled := accounttype.CompileTypes(types)
	var ephemeral []accounttype.CompiledType
	for _, candidate := range compiled {
		if candidate.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			ephemeral = append(ephemeral, candidate)
		}
	}
	if len(ephemeral) == 0 {
		return nil, nil
	}

	return removed, func(address string) bool {
		winner := accounttype.FindMatchingType(address, compiled)

		return winner != nil && winner.GetName() == name && accounttype.FindMatchingType(address, ephemeral) != nil
	}
}

// ScanAccountTypeReclassification visits non-EPHEMERAL incarnations that
// match a changed type's pattern and the optional additional address filter.
func ScanAccountTypeReclassification(ctx context.Context, reader dal.PebbleReader, ledger string, accountType *commonpb.AccountType, include func(string) bool, visit func(domain.AccountKey, *commonpb.AccountIncarnation) error) error {
	if accountType == nil {
		return nil
	}
	segments, err := accounttype.ParsePattern(accountType.GetPattern())
	if err != nil {
		// The order processor records malformed patterns as an audited business
		// failure. No account can be reclassified by that order.
		return nil
	}
	if err := accounttype.ValidateSegmentTypes(segments, accountType.GetSegmentTypes()); err != nil {
		return nil
	}

	ledgerPrefix := (domain.AccountKey{LedgerName: ledger}).Bytes()
	prefix := append([]byte{dal.ZoneAttributes, dal.SubAttrAccountIncarnation}, ledgerPrefix...)
	// The account address follows the fixed-width ledger key. Leading fixed
	// segments narrow the iterator; a leading variable requires the full
	// ledger range. The full pattern still decides membership below.
	for i, segment := range segments {
		if segment.Kind != accounttype.SegmentFixed {
			break
		}
		prefix = append(prefix, segment.Value...)
		if i+1 < len(segments) {
			prefix = append(prefix, ':')
		}
	}
	iter, err := dal.NewBoundedIter(reader, prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return fmt.Errorf("scanning account incarnations: %w", err)
	}
	defer func() { _ = iter.Close() }()

	for valid := iter.First(); valid; valid = iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		account := string(iter.Key()[2+len(ledgerPrefix):])
		if _, matches := accounttype.MatchAddress(account, segments); !matches || include != nil && !include(account) {
			continue
		}
		value, err := iter.ValueAndErr()
		if err != nil {
			return fmt.Errorf("reading account incarnation %q: %w", account, err)
		}
		row := &commonpb.AccountIncarnation{}
		if err := row.UnmarshalVT(value); err != nil {
			return fmt.Errorf("decoding account incarnation %q: %w", account, err)
		}
		if row.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			key := domain.AccountKey{LedgerName: ledger, Account: account}
			if err := visit(key, row); err != nil {
				return err
			}
		}
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("scanning account incarnations: %w", err)
	}

	return nil
}
