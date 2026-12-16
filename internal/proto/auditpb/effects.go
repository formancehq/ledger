package auditpb

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
)

// Digest authenticates the deterministic representation of the private
// effects through the private record's audit preimage.
func (m *AuditEffects) Digest() []byte {
	digest := sha256.Sum256(m.MarshalDeterministicVT(nil))

	return digest[:]
}

// VerifyEffectsDigest checks that the stored effects match the digest in the
// audit header. The store checker additionally verifies the audit chain.
func (m *AuditRecord) VerifyEffectsDigest() error {
	entry, effects := m.GetEntry(), m.GetEffects()
	if entry == nil {
		return errors.New("missing audit header")
	}
	success := entry.GetSuccess()
	if effects == nil {
		if success.GetMinLogSequence() != 0 || success.GetMaxLogSequence() != 0 || len(m.GetEffectsHash()) != 0 {
			return fmt.Errorf("audit entry %d is missing committed effects", entry.GetSequence())
		}

		return nil
	}
	if success == nil || !bytes.Equal(m.GetEffectsHash(), effects.Digest()) {
		return fmt.Errorf("audit entry %d committed effects digest mismatch", entry.GetSequence())
	}

	return nil
}

// VerifyEffects validates the digest and the complete log range before a fold.
func (m *AuditRecord) VerifyEffects() error {
	if err := m.VerifyEffectsDigest(); err != nil {
		return err
	}
	entry := m.GetEntry()
	success, effects := entry.GetSuccess(), m.GetEffects()

	first, last := success.GetMinLogSequence(), success.GetMaxLogSequence()
	logs := effects.GetLogs()
	count := uint64(len(logs))
	if count == 0 {
		if first == 0 && last == 0 {
			return nil
		}
	} else if first != 0 && last >= first && last-first == count-1 {
		for offset, log := range logs {
			if log.GetSequence() != first+uint64(offset) {
				return fmt.Errorf("audit entry %d has non-contiguous committed logs", entry.GetSequence())
			}
		}

		return nil
	}

	return fmt.Errorf("audit entry %d has an inconsistent committed log range", entry.GetSequence())
}
