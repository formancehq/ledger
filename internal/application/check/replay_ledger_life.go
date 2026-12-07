package check

import (
	"fmt"
)

const replayPrefixLedgerLife = 'l'

type ledgerLife byte

const (
	ledgerLive ledgerLife = 1 << iota
	ledgerDeleted
)

// Keep the last ledger hot during log replay and ledger-scoped scans. All
// other liveness and deletion evidence stays in the scratch store.
type ledgerLifeCache struct {
	name   string
	state  ledgerLife
	loaded bool
}

func (s *replayStore) ledgerLife(ledger string) (ledgerLife, error) {
	if s.ledgerLifeCache.loaded && s.ledgerLifeCache.name == ledger {
		return s.ledgerLifeCache.state, nil
	}

	data, found, err := s.db.Get(replayKey(replayPrefixLedgerLife, []byte(ledger)))
	if err != nil {
		return 0, fmt.Errorf("reading replay lifecycle for ledger %q: %w", ledger, err)
	}
	var state ledgerLife
	if found {
		if len(data) != 1 || ledgerLife(data[0]) & ^(ledgerLive|ledgerDeleted) != 0 {
			return 0, fmt.Errorf("invalid replay lifecycle for ledger %q", ledger)
		}
		state = ledgerLife(data[0])
	}

	s.ledgerLifeCache = ledgerLifeCache{name: ledger, state: state, loaded: true}

	return state, nil
}

func (s *replayStore) observeLedgerLife(ledger string, live bool) error {
	state := ledgerDeleted
	if live {
		before, err := s.ledgerLife(ledger)
		if err != nil {
			return err
		}
		// Deletion evidence still names the origin of surviving rows if a
		// later log creates a ledger with the same name.
		state = before | ledgerLive
	}
	if err := s.db.Set(replayKey(replayPrefixLedgerLife, []byte(ledger)), []byte{byte(state)}); err != nil {
		return fmt.Errorf("writing replay lifecycle for ledger %q: %w", ledger, err)
	}
	s.ledgerLifeCache = ledgerLifeCache{name: ledger, state: state, loaded: true}

	return nil
}
