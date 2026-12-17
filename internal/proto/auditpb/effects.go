package auditpb

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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

// LogCoordinates describes the sequence and date implied by a log's position
// in the audit entry.
type LogCoordinates struct {
	Sequence uint64
	Date     *commonpb.Timestamp
}

func (c LogCoordinates) ValidateSequence(stored uint64) error {
	if stored != 0 {
		return fmt.Errorf("log at key %d carries sequence %d", c.Sequence, stored)
	}

	return nil
}

func (c LogCoordinates) validate(log *commonpb.Log) error {
	if err := c.ValidateSequence(log.GetSequence()); err != nil {
		return err
	}
	if c.Date == nil || log.GetPayload().GetApply().GetLog().GetDate() != nil {
		return fmt.Errorf("invalid stored log date at sequence %d", c.Sequence)
	}

	return nil
}

// Restore fills the implicit coordinates on a freshly decoded log.
func (c LogCoordinates) Restore(log *commonpb.Log) error {
	if err := c.validate(log); err != nil {
		return err
	}
	log.Sequence = c.Sequence
	if ledgerLog := log.GetPayload().GetApply().GetLog(); ledgerLog != nil {
		ledgerLog.Date = c.Date.CloneVT()
	}

	return nil
}

// CommittedLogs returns logs with their public coordinates after VerifyEffects.
// The resulting logs and their shared payloads are read-only.
func (m *AuditRecord) CommittedLogs() []*commonpb.Log {
	effects := m.GetEffects()
	if len(effects.GetLogs()) == 0 {
		return nil
	}

	first := m.GetEntry().GetSuccess().GetMinLogSequence()
	date := m.GetEntry().GetTimestamp()
	logs := make([]*commonpb.Log, len(effects.GetLogs()))
	for i, log := range effects.GetLogs() {
		logs[i] = log.WithCoordinates(first+uint64(i), date)
	}

	return logs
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
			coords := LogCoordinates{Sequence: first + uint64(offset), Date: entry.GetTimestamp()}
			if err := coords.validate(log); err != nil {
				return fmt.Errorf("audit entry %d: %w", entry.GetSequence(), err)
			}
		}

		return nil
	}

	return fmt.Errorf("audit entry %d has an inconsistent committed log range", entry.GetSequence())
}
