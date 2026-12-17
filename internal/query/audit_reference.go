package query

import (
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// visitAuditMessage visits the length-delimited fields of a private audit
// message without decoding or copying their payloads. The field numbers used
// by its callers are declared in audit.proto.
func visitAuditMessage(wire []byte, visit func(protowire.Number, []byte, []byte) error) error {
	for len(wire) != 0 {
		field, kind, tagLen := protowire.ConsumeTag(wire)
		if tagLen < 0 {
			return protowire.ParseError(tagLen)
		}
		if kind != protowire.BytesType {
			n := protowire.ConsumeFieldValue(field, kind, wire[tagLen:])
			if n < 0 {
				return protowire.ParseError(n)
			}
			wire = wire[tagLen+n:]

			continue
		}

		payload, n := protowire.ConsumeBytes(wire[tagLen:])
		if n < 0 {
			return protowire.ParseError(n)
		}
		if err := visit(field, payload, wire[:tagLen+n]); err != nil {
			return err
		}
		wire = wire[tagLen+n:]
	}

	return nil
}

// readAuditEffectLogs borrows the log payloads and optionally decodes transient
// volumes for replay. Both forms use their own field, so a missing sequence
// in a legacy log cannot be mistaken for an implicit sequence.
func readAuditEffectLogs(wire []byte, transient *auditpb.AuditEffects) (logs [][]byte, compact bool, err error) {
	err = visitAuditMessage(wire, func(field protowire.Number, payload, encoded []byte) error {
		switch field {
		case 1, 3: // AuditEffects.logs and AuditEffects.compact_logs
			isCompact := field == 3
			if len(logs) != 0 && compact != isCompact {
				return errors.New("audit effects mix full and compact logs")
			}
			compact = isCompact
			logs = append(logs, payload)
		case 2: // AuditEffects.transient_volumes
			if transient != nil {
				return transient.UnmarshalVT(encoded)
			}
		}

		return nil
	})

	return logs, compact, err
}

// readAuditReference opens the header and borrows the effects wire bytes
// from the owned value fetched by GetValue. Raw postings backfills can decode
// only the log fields they need without re-marshaling unrelated logs.
func readAuditReference(reader dal.PebbleGetter, sequence uint64) (*auditpb.AuditEntry, []byte, error) {
	key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(sequence).Build()
	value, err := dal.GetValue(reader, key)
	if err != nil {
		return nil, nil, err
	}

	var header *auditpb.AuditEntry
	var effects []byte
	err = visitAuditMessage(value, func(field protowire.Number, payload, _ []byte) error {
		switch field {
		case 1: // AuditRecord.entry
			if header != nil {
				return errors.New("duplicate audit header")
			}
			header = &auditpb.AuditEntry{}

			return header.UnmarshalVT(payload)
		case 2: // AuditRecord.effects
			if effects != nil {
				return errors.New("duplicate audit effects")
			}
			effects = payload
		}

		return nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("decoding referenced audit record %d: %w", sequence, err)
	}
	if header.GetSequence() != sequence || header.GetSuccess() == nil {
		return nil, nil, fmt.Errorf("reference to missing or unsuccessful audit record %d", sequence)
	}

	return header, effects, nil
}

// auditLogPayloads owns the wire bytes for the most recently resolved audit
// record. The raw slices allow decoding one log without decoding its siblings.
type auditLogPayloads struct {
	audit       uint64
	first, last uint64
	logs        [][]byte
	date        *commonpb.Timestamp
	compact     bool
}

func (p *auditLogPayloads) contains(sequence uint64) bool {
	return p.audit != 0 && sequence >= p.first && sequence <= p.last
}

func (p *auditLogPayloads) load(reader dal.PebbleGetter, audit uint64) error {
	if p.audit == audit {
		return nil
	}
	header, effects, err := readAuditReference(reader, audit)
	if err != nil {
		return err
	}
	logs, compact, err := readAuditEffectLogs(effects, nil)
	if err != nil {
		return fmt.Errorf("reading logs in audit record %d: %w", audit, err)
	}
	first, last := header.GetSuccess().GetMinLogSequence(), header.GetSuccess().GetMaxLogSequence()
	if first == 0 || last < first || len(logs) == 0 || last-first != uint64(len(logs))-1 {
		return fmt.Errorf("audit record %d has an inconsistent log range [%d, %d]", audit, first, last)
	}
	*p = auditLogPayloads{audit: audit, first: first, last: last, logs: logs, date: header.GetTimestamp(), compact: compact}

	return nil
}

func (p *auditLogPayloads) loadIndexedRange(reader dal.PebbleGetter, end uint64, value []byte) error {
	audit, err := dal.DecodeLogReference(value)
	if err != nil {
		return err
	}
	if err := p.load(reader, audit); err != nil {
		return err
	}
	if p.last != end {
		return fmt.Errorf("log range key ends at %d but audit record %d ends at %d", end, audit, p.last)
	}

	return nil
}

func (p *auditLogPayloads) decode(sequence uint64, log *commonpb.Log) error {
	if !p.contains(sequence) {
		return fmt.Errorf("audit record %d does not cover log %d", p.audit, sequence)
	}
	if err := log.UnmarshalVT(p.logs[sequence-p.first]); err != nil {
		return fmt.Errorf("decoding log %d: %w", sequence, err)
	}

	return (auditpb.LogCoordinates{Sequence: sequence, Date: p.date, Compact: p.compact}).Restore(log)
}

func (p *auditLogPayloads) decodePoint(reader dal.PebbleGetter, sequence uint64, value []byte, log *commonpb.Log) error {
	audit, err := dal.DecodeLogReference(value)
	if err != nil {
		return err
	}
	if audit == 0 {
		if err := log.UnmarshalVT(value); err != nil {
			return fmt.Errorf("decoding log %d: %w", sequence, err)
		}

		return nil
	}
	if err := p.load(reader, audit); err != nil {
		return err
	}

	return p.decode(sequence, log)
}
