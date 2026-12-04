package check

const (
	replayPrefixAuditNextTransaction = 'N'
	replayPrefixAuditLedgerCreation  = 'L'
)

func (s *chainBoundState) nextTransaction(ledger string) (uint64, bool, error) {
	if s.logEvidence.replay == nil {
		id, found := s.nextTxID[ledger]

		return id, found, nil
	}

	return s.logEvidence.readPoint(replayKey(replayPrefixAuditNextTransaction, []byte(ledger)))
}

func (s *chainBoundState) setNextTransaction(ledger string, id uint64) error {
	if s.logEvidence.replay == nil {
		s.nextTxID[ledger] = id

		return nil
	}

	return s.logEvidence.writePoint(replayKey(replayPrefixAuditNextTransaction, []byte(ledger)), id)
}

func (s *chainBoundState) rollbackTransactionSlot(ledger string) error {
	next, found, err := s.nextTransaction(ledger)
	if err != nil || !found || next <= 1 {
		return err
	}

	return s.setNextTransaction(ledger, next-1)
}

func (s *chainBoundState) observeLedgerCreation(ledger string) error {
	if _, found, err := s.nextTransaction(ledger); err != nil {
		return err
	} else if !found {
		if err := s.setNextTransaction(ledger, 1); err != nil {
			return err
		}
	}
	if s.logEvidence.replay == nil {
		s.ledgerCreationSeen[ledger] = struct{}{}

		return nil
	}

	return s.logEvidence.writePoint(replayKey(replayPrefixAuditLedgerCreation, []byte(ledger)), 1)
}

func (s *chainBoundState) ledgerCreationWitnessed(ledger string) (bool, error) {
	if s.logEvidence.replay == nil {
		_, found := s.ledgerCreationSeen[ledger]

		return found, nil
	}
	_, found, err := s.logEvidence.readPoint(replayKey(replayPrefixAuditLedgerCreation, []byte(ledger)))

	return found, err
}
