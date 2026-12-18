package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AuditReplayRecord exposes the committed effects without decoding individual logs.
// Log payloads are copied before the primary iterator advances.
type AuditReplayRecord struct {
	Entry   *auditpb.AuditEntry
	Effects *auditpb.AuditTransientEffects
	Logs    [][]byte
}

type AuditReplayCursor struct {
	iter    *pebble.Iterator
	started bool
	logs    *AuditLogReader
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

	return &AuditReplayCursor{iter: iter, logs: NewAuditLogReader(reader)}, nil
}

func (c *AuditReplayCursor) Close() error {
	return errors.Join(c.iter.Close(), c.logs.Close())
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

	sequence := binary.BigEndian.Uint64(key[2:])
	record := &auditpb.AuditRecord{}
	if err := record.UnmarshalVT(value); err != nil {
		return AuditReplayRecord{}, err
	}
	if record.GetEntry().GetSequence() != sequence {
		return AuditReplayRecord{}, fmt.Errorf("invalid audit replay header at sequence %d", sequence)
	}
	replay := AuditReplayRecord{Entry: record.GetEntry(), Effects: record.GetEffects()}
	if err := c.logs.walk(ctx, record, func(_ uint64, value []byte) error {
		replay.Logs = append(replay.Logs, bytes.Clone(value))

		return nil
	}); err != nil {
		return AuditReplayRecord{}, err
	}

	return replay, nil
}
