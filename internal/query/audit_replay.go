package query

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AuditReplayRecord exposes the committed effects without decoding individual logs.
// Log payloads borrow the iterator's value until the next call or Close.
type AuditReplayRecord struct {
	Entry   *auditpb.AuditEntry
	Effects *auditpb.AuditEffects // TransientVolumes only
	Logs    [][]byte
}

type AuditReplayCursor struct {
	iter    *pebble.Iterator
	started bool
}

func ReadAuditReplayRecords(reader dal.PebbleReader, after uint64) (*AuditReplayCursor, error) {
	lower := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(after + 1).Build()
	upper := dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryAudit)
	if after == math.MaxUint64 {
		lower = upper
	}
	iter, err := dal.NewBoundedIter(reader, lower, upper)
	if err != nil {
		return nil, err
	}

	return &AuditReplayCursor{iter: iter}, nil
}

func (c *AuditReplayCursor) Close() error {
	return c.iter.Close()
}

func (c *AuditReplayCursor) Next(ctx context.Context) (AuditReplayRecord, error) {
	if err := ctx.Err(); err != nil {
		return AuditReplayRecord{}, err
	}
	move := c.iter.Next
	if !c.started {
		c.started = true
		move = c.iter.First
	}
	if !move() {
		if err := c.iter.Error(); err != nil {
			return AuditReplayRecord{}, err
		}

		return AuditReplayRecord{}, io.EOF
	}

	key := c.iter.Key()
	if len(key) != 10 {
		return AuditReplayRecord{}, errors.New("invalid audit replay key")
	}
	value, err := c.iter.ValueAndErr()
	if err != nil {
		return AuditReplayRecord{}, err
	}

	return decodeAuditReplayRecord(binary.BigEndian.Uint64(key[2:]), value)
}

func decodeAuditReplayRecord(sequence uint64, value []byte) (AuditReplayRecord, error) {
	var record AuditReplayRecord
	var effectsWire, digest []byte
	err := visitAuditMessage(value, func(field protowire.Number, payload, _ []byte) error {
		switch field {
		case 1: // AuditRecord.entry
			record.Entry = &auditpb.AuditEntry{}

			return record.Entry.UnmarshalVT(payload)
		case 2: // AuditRecord.effects
			effectsWire = payload
		case 3: // AuditRecord.effects_hash
			digest = payload
		}

		return nil
	})
	if err != nil {
		return AuditReplayRecord{}, err
	}
	if record.Entry == nil || record.Entry.GetSequence() != sequence {
		return AuditReplayRecord{}, fmt.Errorf("invalid audit replay header at sequence %d", sequence)
	}
	if effectsWire == nil {
		if len(digest) != 0 {
			return AuditReplayRecord{}, fmt.Errorf("missing effects at audit sequence %d", sequence)
		}

		return record, nil
	}

	// The FSM stores the same deterministic encoding it hashes. Hashing the
	// nested bytes directly preserves the selective decoding used by backfills.
	actual := sha256.Sum256(effectsWire)
	if record.Entry.GetSuccess() == nil || !bytes.Equal(actual[:], digest) {
		return AuditReplayRecord{}, fmt.Errorf("invalid effects digest at audit sequence %d", sequence)
	}
	record.Effects = &auditpb.AuditEffects{}
	err = visitAuditMessage(effectsWire, func(field protowire.Number, payload, encoded []byte) error {
		switch field {
		case 1: // AuditEffects.logs
			record.Logs = append(record.Logs, payload)
		case 2: // AuditEffects.transient_volumes
			return record.Effects.UnmarshalVT(encoded)
		}

		return nil
	})

	return record, err
}
