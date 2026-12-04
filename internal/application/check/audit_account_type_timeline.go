package check

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
)

const replayPrefixAccountTypeTimeline = 'Y'

func accountTypeIdentity(ledger, name string) []byte {
	return metadataWitnessIdentity(replayPrefixAccountTypeTimeline, ledger, name, "")
}

func (s *chainBoundState) appendAccountType(ledger, name string, seq uint64, present bool) error {
	if s.logEvidence.replay == nil {
		appendAccountTypeMutation(s.accountTypes, ledger, name, seq, present)

		return nil
	}

	identity := accountTypeIdentity(ledger, name)
	last, found, err := s.logEvidence.readPoint(identity)
	if err != nil {
		return err
	}
	tree := s.logEvidence.replay.db
	key := binary.BigEndian.AppendUint64(bytes.Clone(identity), seq)
	if found && seq < last {
		// The old verifier scans append order backwards, so a later
		// append dominates earlier records at any sequence >= seq.
		// Remove that tail to preserve the same answer for every
		// strict-predecessor query even after an out-of-order fold.
		end := append(binary.BigEndian.AppendUint64(bytes.Clone(identity), math.MaxUint64), 0)
		if err := tree.DeleteRange(key, end); err != nil {
			return fmt.Errorf("truncating audit account-type timeline at log %d: %w", seq, err)
		}
	}
	var value [1]byte
	if present {
		value[0] = 1
	}
	if err := tree.Set(key, value[:]); err != nil {
		return fmt.Errorf("writing audit account-type timeline at log %d: %w", seq, err)
	}

	return s.logEvidence.writePoint(identity, seq)
}

func (s *chainBoundState) accountTypeBefore(ledger, name string, seq uint64) (bool, error) {
	if s.logEvidence.replay == nil {
		present, _ := mutationStateWithWitness(s.accountTypes[ledger][name], seq)

		return present, nil
	}

	return s.timelineBefore(accountTypeIdentity(ledger, name), seq)
}
