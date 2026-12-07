package check

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const primaryScanPageRows = 16_384

// primaryScan periodically releases its reference to Pebble's current
// read state. A long scan otherwise keeps old tables alive after a
// concurrent compaction has replaced them. The caller must supply a pinned
// snapshot: reopening a cursor must never change which rows it sees.
type primaryScan struct {
	reader    dal.PebbleReader
	iter      *pebble.Iterator
	opts      pebble.IterOptions
	lastKey   []byte
	rows      int
	pageRows  int
	err       error
	suspended bool
	exhausted bool
}

// primaryOrderedReader lets shared projection visitors renew their Pebble
// cursor without changing how those visitors read keys and values.
type primaryOrderedReader struct{ dal.PebbleReader }

func (r primaryOrderedReader) OpenScan(lower, upper []byte) (dal.OrderedIterator, error) {
	return openPrimaryScan(r.PebbleReader, lower, upper)
}

func openPrimaryScan(reader dal.PebbleReader, lower, upper []byte) (*primaryScan, error) {
	return openPrimaryScanWithLimit(reader, lower, upper, primaryScanPageRows)
}

func openPrimaryScanWithLimit(reader dal.PebbleReader, lower, upper []byte, pageRows int) (*primaryScan, error) {
	scan := &primaryScan{
		reader: reader, pageRows: pageRows,
		opts: pebble.IterOptions{LowerBound: bytes.Clone(lower), UpperBound: bytes.Clone(upper)},
	}
	iter, err := reader.NewIter(&scan.opts)
	if err != nil {
		return nil, err
	}
	scan.iter = iter

	return scan, nil
}

func (s *primaryScan) First() bool {
	if !s.position() || s.rows >= s.pageRows && !s.refresh() {
		return false
	}

	return s.record(s.iter.First())
}

func (s *primaryScan) SeekGE(key []byte) bool {
	if !s.position() {
		return false
	}
	if s.rows >= s.pageRows {
		// The requested key may borrow storage from the old iterator.
		s.lastKey = append(s.lastKey[:0], key...)
		if !s.refresh() {
			return false
		}
		key = s.lastKey
	}

	return s.record(s.iter.SeekGE(key))
}

func (s *primaryScan) Next() bool {
	if !s.suspended {
		if !s.Valid() {
			return false
		}
		if s.rows >= s.pageRows && s.suspend() != nil {
			return false
		}
	}
	if s.suspended {
		s.suspended = false
		if !s.reopen() {
			return false
		}
		// Seek to the last row, then advance once. This works for
		// arbitrary physical keys, including malformed ones. The saved
		// row must still exist in the exact same snapshot.
		if !s.iter.SeekGE(s.lastKey) || !bytes.Equal(s.lastKey, s.iter.Key()) {
			s.err = errors.Join(errors.New("previous checker row missing from pinned snapshot"), s.iter.Error())

			return false
		}
	}

	return s.record(s.iter.Next())
}

// suspend releases the current read state before work that can take
// arbitrarily long. Call it only after consuming any borrowed key or value.
func (s *primaryScan) suspend() error {
	s.lastKey = append(s.lastKey[:0], s.iter.Key()...)
	s.suspended = s.closePage()

	return s.err
}

func (s *primaryScan) canMove() bool {
	return s.err == nil && s.iter != nil
}

// A caller may seek back into the same snapshot after exhausting a page.
// In the meantime an idle cursor must not retain a pre-compaction version.
func (s *primaryScan) position() bool {
	if s.exhausted {
		s.exhausted = false

		return s.reopen()
	}

	return s.canMove()
}

func (s *primaryScan) record(valid bool) bool {
	if valid {
		s.rows++
	} else {
		s.err = s.iter.Error()
		if s.err == nil {
			s.exhausted = s.closePage()
		}
	}

	return valid
}

func (s *primaryScan) refresh() bool {
	return s.closePage() && s.reopen()
}

func (s *primaryScan) closePage() bool {
	defer func() { s.iter = nil }()
	if err := s.iter.Close(); err != nil {
		s.err = fmt.Errorf("closing prior primary scan page: %w", err)

		return false
	}

	return true
}

func (s *primaryScan) reopen() bool {
	next, err := s.reader.NewIter(&s.opts)
	s.iter = next
	if err != nil {
		s.err = fmt.Errorf("opening next primary scan page: %w", err)

		return false
	}
	s.rows = 0

	return true
}

func (s *primaryScan) Valid() bool                  { return s.canMove() && s.iter.Valid() }
func (s *primaryScan) Key() []byte                  { return s.iter.Key() }
func (s *primaryScan) ValueAndErr() ([]byte, error) { return s.iter.ValueAndErr() }
func (s *primaryScan) LazyValue() pebble.LazyValue  { return s.iter.LazyValue() }

func (s *primaryScan) Error() error {
	if s.err != nil || s.iter == nil {
		return s.err
	}

	return s.iter.Error()
}

func (s *primaryScan) Close() error {
	err := s.Error()
	s.suspended, s.exhausted = false, false
	if s.iter != nil {
		err = errors.Join(err, s.iter.Close())
		s.iter = nil
	}

	return err
}

func openPrimaryAuditEntries(reader dal.PebbleReader) (*dal.ProtoCursor[*auditpb.AuditEntry], error) {
	rows, err := openPrimaryScan(reader, []byte{dal.ZoneHistory, dal.SubHistoryAudit},
		dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryAudit))
	if err != nil {
		return nil, err
	}

	return dal.NewProtoCursor[*auditpb.AuditEntry](rows), nil
}
