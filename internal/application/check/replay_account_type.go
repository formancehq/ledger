package check

import (
	"context"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const replayPrefixAccountType = 'b'

func replayAccountTypePrefix(ledger string) []byte {
	key := make([]byte, 1+dal.LedgerNameFixedSize)
	key[0] = replayPrefixAccountType
	copy(key[1:], ledger)

	return key
}

func (s *replayStore) seedAccountTypes(ledger string, types map[string]*commonpb.AccountType) error {
	if len(types) == 0 {
		return nil
	}
	if err := s.deleteLedgerRows(replayPrefixAccountType, ledger); err != nil {
		return err
	}
	for name, definition := range types {
		if err := s.putReplayAccountType(ledger, name, definition); err != nil {
			return err
		}
	}

	return nil
}

func (s *replayStore) putReplayAccountType(ledger, name string, definition *commonpb.AccountType) error {
	if definition == nil {
		return nil
	}
	raw, err := definition.MarshalVT()
	if err != nil {
		return fmt.Errorf("encoding replay account type: %w", err)
	}
	if err := s.db.Set(append(replayAccountTypePrefix(ledger), name...), raw); err != nil {
		return fmt.Errorf("saving replay account type: %w", err)
	}
	s.noAccountTypesKnown = false

	return nil
}

func (s *replayStore) AddAccountType(ledger string, definition *commonpb.AccountType) error {
	return s.putReplayAccountType(ledger, definition.GetName(), definition)
}

func (s *replayStore) RemoveAccountType(ledger, name string) error {
	if err := s.db.Delete(append(replayAccountTypePrefix(ledger), name...)); err != nil {
		return fmt.Errorf("deleting replay account type: %w", err)
	}

	return nil
}

func (s *replayStore) matchAccountType(ctx context.Context, ledger, address string) (_ commonpb.AccountTypeReader, retErr error) {
	if s.noAccountTypesKnown && s.noAccountTypesLedger == ledger {
		return nil, nil
	}
	prefix := replayAccountTypePrefix(ledger)
	iter := s.db.Iter(prefix, dal.PrefixUpperBound(prefix))
	defer func() { retErr = errors.Join(retErr, iter.Close()) }()

	first := iter.First()
	if !first {
		if err := iter.Error(); err != nil {
			return nil, fmt.Errorf("reading replay account types: %w", err)
		}
		s.noAccountTypesKnown, s.noAccountTypesLedger = true, ledger

		return nil, nil
	}

	best := accounttype.FindMatchingNamedTypeStream(address, func(yield func(string, commonpb.AccountTypeReader) bool) {
		for valid := first; valid; valid = iter.Next() {
			if err := ctx.Err(); err != nil {
				retErr = err

				return
			}
			raw, err := iter.ValueAndErr()
			if err != nil {
				retErr = fmt.Errorf("reading replay account type: %w", err)

				return
			}
			var definition commonpb.AccountType
			if err := definition.UnmarshalVT(raw); err != nil {
				retErr = fmt.Errorf("decoding replay account type: %w", err)

				return
			}
			if !yield(string(iter.Key()[len(prefix):]), definition.AsReader()) {
				return
			}
		}
	})
	if retErr != nil {
		return nil, retErr
	}
	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("iterating replay account types: %w", err)
	}

	return best, nil
}
