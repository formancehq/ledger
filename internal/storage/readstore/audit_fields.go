package readstore

import (
	"errors"
	"fmt"
	"strings"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AuditFieldBit identifies one of the eight secondary fields in the selection.
func AuditFieldBit(field byte) byte { return 1 << (field - 1) }

// AuditFieldName is the audit query field's public spelling.
func AuditFieldName(field byte) string {
	switch field {
	case AuditFieldOutcome:
		return "outcome"
	case AuditFieldLedger:
		return "ledger"
	case AuditFieldCallerSubject:
		return "caller_subject"
	case AuditFieldOrderType:
		return "order_type"
	case AuditFieldTimestamp:
		return "timestamp"
	case AuditFieldProposalID:
		return "proposal_id"
	case AuditFieldLogSeq:
		return "log_seq"
	case AuditFieldIdempotencyKey:
		return "idempotency_key"
	default:
		return fmt.Sprintf("unknown(%d)", field)
	}
}

// ParseAuditDisabledFields validates each raw, comma-separated flag occurrence.
// Sequence reads use the primary audit. Sequence is not a configurable field.
func ParseAuditDisabledFields(values []string) (byte, error) {
	var disabled byte
	for _, value := range values {
		for name := range strings.SplitSeq(value, ",") {
			field, ok := auditFieldByName(name)
			if !ok {
				return 0, fmt.Errorf("unknown audit secondary index field %q", name)
			}
			disabled |= AuditFieldBit(field)
		}
	}

	return disabled, nil
}

func auditFieldByName(name string) (byte, bool) {
	for field := AuditFieldOutcome; field <= AuditFieldIdempotencyKey; field++ {
		if name == AuditFieldName(field) {
			return field, true
		}
	}

	return 0, false
}

// SetAuditDisabledFields installs the node-local selection before the worker starts.
func (s *Store) SetAuditDisabledFields(fields byte) {
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	s.auditDisabledFields = fields
}

// AuditDisabledFields returns live configuration, or the selection captured in
// a frozen query checkpoint. It does not substitute today's flags for history.
func (s *Store) AuditDisabledFields() (byte, error) {
	if s.Frozen() {
		return s.ReadAuditDisabledFields()
	}
	s.progressMu.Lock()
	defer s.progressMu.Unlock()

	return s.auditDisabledFields, nil
}

// ReadAuditDisabledFields returns the persisted selection. Missing means all
// fields, preserving existing projections without forcing an upgrade rebuild.
func (s *Store) ReadAuditDisabledFields() (byte, error) {
	return ReadAuditDisabledFieldsFrom(s.db)
}

// ReadAuditDisabledFieldsFrom binds selection checks to the candidate snapshot.
func ReadAuditDisabledFieldsFrom(reader dal.PebbleGetter) (byte, error) {
	value, closer, err := reader.Get([]byte{PrefixInternal, SubInternalAuditDisabledFields})
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("reading audit field selection: %w", err)
	}
	defer func() { _ = closer.Close() }()
	if len(value) != 1 {
		return 0, fmt.Errorf("malformed audit field selection %x", value)
	}

	return value[0], nil
}

// WriteAuditDisabledFields belongs in the same reset batch as the rows and cursors.
func WriteAuditDisabledFields(batch *dal.WriteSession, fields byte) error {
	return batch.SetBytes([]byte{PrefixInternal, SubInternalAuditDisabledFields}, []byte{fields})
}
