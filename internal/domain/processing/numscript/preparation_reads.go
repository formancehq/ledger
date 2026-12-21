package numscript

import (
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
)

// WithPreparationReads wraps the VM's covered value source.
func WithPreparationReads(source ValueSource, ledger string, journal *domain.PreparationReadJournal) ValueSource {
	if journal == nil {
		return source
	}

	return &preparationValueSource{source: source, ledger: ledger, journal: journal}
}

type preparationValueSource struct {
	source    ValueSource
	ledger    string
	journal   *domain.PreparationReadJournal
	discovery *DiscoveryResult
	readError error
}

func (s *preparationValueSource) Balance(account, asset, color string) (*big.Int, error) {
	key := domain.NewVolumeKey(s.ledger, account, asset, color)
	balance, journalErr, readErr := domain.ReadPreparationAttribute(s.journal, attrcode.Volume, key,
		func() (*big.Int, error) { return s.source.Balance(account, asset, color) },
		func(balance *big.Int) (string, bool) {
			if balance == nil {
				return "0", true
			}

			return balance.String(), true
		})
	if readErr != nil {
		s.readError = readErr

		return nil, readErr
	}
	if journalErr != nil {
		return balance, journalErr
	}
	if s.discovery != nil {
		s.discovery.ReadVolumes[key] = struct{}{}
	}

	return balance, nil
}

func (s *preparationValueSource) Metadata(account, key string) (string, bool, error) {
	canonical := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: s.ledger, Account: account}, Key: key}
	type observation struct {
		value   string
		present bool
	}
	metadata, journalErr, readErr := domain.ReadPreparationAttribute(s.journal, attrcode.Metadata, canonical,
		func() (observation, error) {
			value, present, err := s.source.Metadata(account, key)

			return observation{value: value, present: present}, err
		},
		func(metadata observation) (string, bool) { return metadata.value, metadata.present })
	if readErr != nil {
		s.readError = readErr

		return "", false, readErr
	}
	if journalErr != nil {
		return metadata.value, metadata.present, journalErr
	}
	if s.discovery != nil {
		s.discovery.ReadMetadata[canonical] = struct{}{}
	}

	return metadata.value, metadata.present, nil
}
