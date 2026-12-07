package check

import (
	"encoding/binary"
	"fmt"
)

const (
	replayPrefixReferenceClaim    = 'C'
	replayPrefixReferenceOwner    = 'O'
	replayPrefixFirstRevert       = 'F'
	replayPrefixUncertainMetadata = 'U'
)

func auditPointKey(prefix byte, ledger string, id []byte) []byte {
	key := binary.AppendUvarint([]byte{prefix}, uint64(len(ledger)))
	key = append(key, ledger...)

	return append(key, id...)
}

func (e *auditLogEvidence) readPoint(key []byte) (uint64, bool, error) {
	data, found, err := e.replay.getPoint(key)
	if err != nil {
		return 0, false, fmt.Errorf("reading audit witness for prefix %q: %w", key[0], err)
	}
	if !found {
		return 0, false, nil
	}

	if len(data) != 8 {
		return 0, false, fmt.Errorf("invalid audit witness for prefix %q", key[0])
	}

	return binary.BigEndian.Uint64(data), true, nil
}

func (e *auditLogEvidence) writePoint(key []byte, value uint64) error {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], value)
	if err := e.replay.putPoint(key, encoded[:]); err != nil {
		return fmt.Errorf("writing audit witness for prefix %q: %w", key[0], err)
	}

	return nil
}

func (s *chainBoundState) observeClaim(ledger, reference string, seq uint64) error {
	if s.logEvidence.replay == nil {
		rememberReferenceClaim(s.references, ledger, reference, seq)

		return nil
	}
	if ledger == "" || reference == "" {
		return nil
	}
	key := auditPointKey(replayPrefixReferenceClaim, ledger, []byte(reference))
	first, exists, err := s.logEvidence.readPoint(key)
	if err != nil || exists && first <= seq {
		return err
	}

	return s.logEvidence.writePoint(key, seq)
}

func (s *chainBoundState) referenceClaim(ledger, reference string) (uint64, bool, error) {
	if s.logEvidence.replay == nil {
		seq, ok := s.references[ledger][reference]

		return seq, ok, nil
	}

	return s.logEvidence.readPoint(auditPointKey(replayPrefixReferenceClaim, ledger, []byte(reference)))
}

func (s *chainBoundState) observeOwner(ledger, reference string, txID uint64) error {
	if s.logEvidence.replay == nil {
		rememberReferenceTxID(s.referenceTxIDs, ledger, reference, txID)

		return nil
	}
	if ledger == "" || reference == "" || txID == 0 {
		return nil
	}
	key := auditPointKey(replayPrefixReferenceOwner, ledger, []byte(reference))
	_, exists, err := s.logEvidence.readPoint(key)
	if err != nil || exists {
		return err
	}

	return s.logEvidence.writePoint(key, txID)
}

func (s *chainBoundState) referenceOwner(ledger, reference string) (uint64, error) {
	if s.logEvidence.replay == nil {
		return s.referenceTxIDs[ledger][reference], nil
	}
	owner, _, err := s.logEvidence.readPoint(auditPointKey(replayPrefixReferenceOwner, ledger, []byte(reference)))

	return owner, err
}

func (s *chainBoundState) observeRevert(ledger string, txID, seq uint64) error {
	if s.logEvidence.replay == nil {
		rememberFirstRevert(s.reverted, ledger, txID, seq)

		return nil
	}
	if txID == 0 {
		return nil
	}
	var id [8]byte
	binary.BigEndian.PutUint64(id[:], txID)
	key := auditPointKey(replayPrefixFirstRevert, ledger, id[:])
	_, exists, err := s.logEvidence.readPoint(key)
	if err != nil || exists {
		return err
	}

	return s.logEvidence.writePoint(key, seq)
}

func (s *chainBoundState) firstRevert(ledger string, txID uint64) (uint64, bool, error) {
	if s.logEvidence.replay == nil {
		seq, ok := s.reverted[ledger][txID]

		return seq, ok, nil
	}
	var id [8]byte
	binary.BigEndian.PutUint64(id[:], txID)

	return s.logEvidence.readPoint(auditPointKey(replayPrefixFirstRevert, ledger, id[:]))
}

func (s *chainBoundState) observeUncertainMetadata(id metadataTimelineKey, seq uint64) error {
	if s.logEvidence.replay == nil {
		if first := s.unreplayedExecutionMetadata[id]; first == 0 || seq < first {
			s.unreplayedExecutionMetadata[id] = seq
		}

		return nil
	}

	key := metadataWitnessIdentity(replayPrefixUncertainMetadata, id.ledger, id.target, id.key)
	first, exists, err := s.logEvidence.readPoint(key)
	if err != nil || exists && first <= seq {
		return err
	}

	return s.logEvidence.writePoint(key, seq)
}

func (s *chainBoundState) metadataStateUncertain(ledger, target, key string, seq uint64) (bool, error) {
	if s.logEvidence.replay == nil {
		first := s.unreplayedExecutionMetadata[metadataTimelineKey{ledger: ledger, target: target, key: key}]

		return first != 0 && first < seq, nil
	}
	physical := metadataWitnessIdentity(replayPrefixUncertainMetadata, ledger, target, key)
	first, exists, err := s.logEvidence.readPoint(physical)

	return exists && first < seq, err
}
