package auditreplay

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	signingCascadeSeen = 2
	signingCascadeRows = 3
	signingCascadeLogs = 4
)

type signingCascade struct {
	scratch dal.PebbleGetter
	open    func() *dal.WriteSession
	id      uint64
	size    uint64
}

func signingCascadePrefix(kind byte, id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{signingScratchZone, kind}, id)
}

func signingCascadeRow(id, position uint64) []byte {
	return binary.BigEndian.AppendUint64(signingCascadePrefix(signingCascadeRows, id), position)
}

func (s *signingIndex) NewCascade(open func() *dal.WriteSession) (state.AuditReplaySigningCascade, error) {
	if s.nextCascadeID == math.MaxUint64 {
		return nil, errors.New("audit replay signing cascade IDs exhausted")
	}
	s.nextCascadeID++

	return &signingCascade{scratch: s.scratch, id: s.nextCascadeID, open: open}, nil
}

func (c *signingCascade) Add(id string) (retErr error) {
	seen := append(signingCascadePrefix(signingCascadeSeen, c.id), id...)
	if _, found, err := c.Position(id); err != nil || found {
		return err
	}
	if c.size == math.MaxUint64 {
		return errors.New("audit replay signing cascade positions exhausted")
	}
	batch := c.open()
	defer func() { retErr = errors.Join(retErr, batch.Cancel()) }()
	var position [8]byte
	binary.BigEndian.PutUint64(position[:], c.size)
	if err := batch.SetBytes(seen, position[:]); err != nil {
		return err
	}
	if err := batch.SetBytes(signingCascadeRow(c.id, c.size), []byte(id)); err != nil {
		return err
	}
	if err := batch.Commit(); err != nil {
		return err
	}
	c.size++

	return nil
}

func (c *signingCascade) Position(id string) (uint64, bool, error) {
	seen := append(signingCascadePrefix(signingCascadeSeen, c.id), id...)
	value, err := dal.GetValue(c.scratch, seen)
	if err != nil || value == nil {
		return 0, false, err
	}
	if len(value) != 8 {
		return 0, false, fmt.Errorf("invalid audit replay signing cascade position for %q", id)
	}

	return binary.BigEndian.Uint64(value), true, nil
}

func (c *signingCascade) At(position uint64) (string, bool, error) {
	if position >= c.size {
		return "", false, nil
	}
	row, err := dal.GetValue(c.scratch, signingCascadeRow(c.id, position))
	if err != nil {
		return "", false, err
	}
	if len(row) == 0 {
		return "", false, fmt.Errorf("missing audit replay signing cascade position %d", position)
	}

	return string(row), true, nil
}

func (c *signingCascade) Stage(batch *dal.WriteSession, sequence uint64) error {
	if c.size == 0 {
		return errors.New("missing audit replay signing cascade root")
	}
	var marker [16]byte
	binary.BigEndian.PutUint64(marker[:8], c.id)
	binary.BigEndian.PutUint64(marker[8:], c.size-1)

	return batch.SetBytes(signingCascadePrefix(signingCascadeLogs, sequence), marker[:])
}

func (c *signingCascade) Prune(batch *dal.WriteSession) error {
	// The root lived at position zero and must not appear in the log list.
	if err := batch.DeleteKey(signingCascadeRow(c.id, 0)); err != nil {
		return err
	}

	return deleteSigningCascadePrefix(batch, signingCascadeSeen, c.id)
}

func (c *signingCascade) Discard() (retErr error) {
	// None of the log mappings committed. Remove the unpublished queue.
	batch := c.open()
	defer func() { retErr = errors.Join(retErr, batch.Cancel()) }()
	if err := deleteSigningCascadePrefix(batch, signingCascadeSeen, c.id); err != nil {
		return err
	}
	if err := deleteSigningCascadePrefix(batch, signingCascadeRows, c.id); err != nil {
		return err
	}

	return batch.Commit()
}

func deleteSigningCascadePrefix(batch *dal.WriteSession, kind byte, id uint64) error {
	prefix := signingCascadePrefix(kind, id)

	return batch.DeleteRangeNoSync(prefix, dal.PrefixUpperBound(prefix))
}

func (*signingIndex) VisitCascade(ctx context.Context, reader dal.OrderedReader, sequence uint64, visit func(string)) (_ bool, retErr error) {
	marker, err := dal.GetValue(reader, signingCascadePrefix(signingCascadeLogs, sequence))
	if err != nil || marker == nil {
		return false, err
	}
	if len(marker) != 16 {
		return false, fmt.Errorf("invalid audit replay signing cascade marker for log %d", sequence)
	}
	id, count := binary.BigEndian.Uint64(marker[:8]), binary.BigEndian.Uint64(marker[8:])
	prefix := signingCascadePrefix(signingCascadeRows, id)
	rows, err := reader.OpenScan(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return false, err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	pos := uint64(0)
	for valid := rows.First(); valid; valid = rows.Next() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		key := rows.Key()
		if pos >= count || len(key) != len(prefix)+8 || binary.BigEndian.Uint64(key[len(prefix):]) != pos+1 {
			return false, fmt.Errorf("unexpected audit replay signing cascade position for log %d", sequence)
		}
		rawID, err := rows.ValueAndErr()
		if err != nil {
			return false, err
		}
		if len(rawID) == 0 {
			return false, fmt.Errorf("empty audit replay signing cascade ID for log %d", sequence)
		}
		visit(string(rawID))
		pos++
	}
	if err := rows.Error(); err != nil {
		return false, err
	}
	if pos != count {
		return false, fmt.Errorf("missing audit replay signing cascade rows for log %d: read %d of %d", sequence, pos, count)
	}

	return true, nil
}
