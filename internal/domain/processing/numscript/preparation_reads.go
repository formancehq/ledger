package numscript

import (
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
)

// WithPreparationReads wraps the resolver or VM's covered value source.
func WithPreparationReads(source ValueSource, ledger string, journal *domain.PreparationReadJournal) ValueSource {
	if journal == nil {
		return source
	}

	return &preparationValueSource{source: source, ledger: ledger, journal: journal}
}

type preparationValueSource struct {
	source               ValueSource
	ledger               string
	journal              *domain.PreparationReadJournal
	discovery            *DiscoveryResult
	mutableReadAttempted bool
	readError            error
}

func (s *preparationValueSource) Balance(account, asset, color string) (*big.Int, error) {
	key := domain.NewVolumeKey(s.ledger, account, asset, color)
	read, readErr := s.journal.Begin(attrcode.Volume, key)
	if readErr != nil {
		return nil, readErr
	}
	s.mutableReadAttempted = true
	balance, err := s.source.Balance(account, asset, color)
	if err != nil {
		s.readError = err

		return nil, err
	}
	if s.discovery != nil {
		s.discovery.ReadVolumes[key] = struct{}{}
	}
	value := "0"
	if balance != nil {
		value = balance.String()
	}

	return balance, read.Observe(value, true)
}

func (s *preparationValueSource) Metadata(account, key string) (string, bool, error) {
	canonical := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: s.ledger, Account: account}, Key: key}
	read, readErr := s.journal.Begin(attrcode.Metadata, canonical)
	if readErr != nil {
		return "", false, readErr
	}
	s.mutableReadAttempted = true
	value, present, err := s.source.Metadata(account, key)
	if err != nil {
		s.readError = err

		return "", false, err
	}

	if s.discovery != nil {
		s.discovery.ReadMetadata[canonical] = struct{}{}
	}

	return value, present, read.Observe(value, present)
}
