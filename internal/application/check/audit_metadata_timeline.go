package check

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

const replayPrefixMetadataTimeline = 'H'

func metadataWitnessIdentity(prefix byte, ledger, target, key string) []byte {
	// Length prefixes prevent aliases even for inputs with embedded separators.
	identity := []byte{prefix}
	for _, field := range [...]string{ledger, target, key} {
		identity = binary.AppendUvarint(identity, uint64(len(field)))
		identity = append(identity, field...)
	}

	return identity
}

func (s *chainBoundState) appendMetadata(ledger, target, key string, seq uint64, present bool) error {
	if s.logEvidence.replay == nil {
		appendMetadataMutation(s.metadata, ledger, target, key, seq, present)

		return nil
	}
	// The in-memory fold keeps equal-sequence writes in append order and
	// reads the last one. Only the last value matters to that lookup.
	physical := binary.BigEndian.AppendUint64(metadataWitnessIdentity(replayPrefixMetadataTimeline, ledger, target, key), seq)
	var value [1]byte
	if present {
		value[0] = 1
	}
	tree := s.logEvidence.replay.db
	if err := tree.Set(physical, value[:]); err != nil {
		return fmt.Errorf("writing audit metadata witness at log %d: %w", seq, err)
	}

	return nil
}

func (s *chainBoundState) removeMetadata(ledger, target, key string, seq uint64) error {
	if s.logEvidence.replay == nil {
		s.removeInMemoryMetadata(ledger, target, key, seq)

		return nil
	}
	physical := binary.BigEndian.AppendUint64(metadataWitnessIdentity(replayPrefixMetadataTimeline, ledger, target, key), seq)
	if err := s.logEvidence.replay.db.Delete(physical); err != nil {
		return fmt.Errorf("removing audit metadata witness at log %d: %w", seq, err)
	}

	return nil
}

func (s *chainBoundState) metadataBefore(ledger, target, key string, seq uint64) (bool, error) {
	if s.logEvidence.replay == nil {
		present, _ := mutationStateWithWitness(s.metadata[ledger][target][key], seq)

		return present, nil
	}

	return s.timelineBefore(metadataWitnessIdentity(replayPrefixMetadataTimeline, ledger, target, key), seq)
}

func (s *chainBoundState) timelineBefore(identity []byte, seq uint64) (bool, error) {
	tree := s.logEvidence.replay.db
	seek := binary.BigEndian.AppendUint64(bytes.Clone(identity), seq)
	lower := binary.BigEndian.AppendUint64(bytes.Clone(identity), 0)
	iter := tree.Iter(lower, nil)

	if !iter.SeekLT(seek) {
		if err := iter.Error(); err != nil {
			return false, fmt.Errorf("seeking audit timeline witness at log %d: %w", seq, err)
		}

		return false, nil
	}
	found := iter.Key()
	if len(found) != len(identity)+8 || !bytes.HasPrefix(found, identity) {
		return false, fmt.Errorf("audit metadata timeline returned a key outside its identity at log %d", seq)
	}
	value, err := iter.ValueAndErr()
	if err != nil {
		return false, fmt.Errorf("reading audit timeline witness at log %d: %w", seq, err)
	}
	if len(value) != 1 || value[0] > 1 {
		return false, fmt.Errorf("invalid audit timeline witness at log %d", seq)
	}

	return value[0] == 1, nil
}
