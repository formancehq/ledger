package check

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// auditItemStream reads AuditItem rows in sequence order using a single
// Pebble iterator instead of opening a bounded iterator per AuditEntry.
// If a caller requests an out-of-order sequence (for example from a tampered
// AuditEntry payload), it falls back to SeekGE to preserve exact parity with
// query.ReadAuditItems.
type auditItemStream struct {
	iter    *pebble.Iterator
	valid   bool
	lastSeq uint64
	hasLast bool
	prefix  [10]byte // [ZoneHistory, SubHistoryAuditItem, bigEndian(seq)]
}

func newAuditItemStream(reader dal.PebbleReader) (*auditItemStream, error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: []byte{dal.ZoneHistory, dal.SubHistoryAuditItem},
		UpperBound: dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryAuditItem),
	})
	if err != nil {
		return nil, fmt.Errorf("creating audit item stream iterator: %w", err)
	}
	s := &auditItemStream{
		iter:  iter,
		valid: iter.First(),
	}
	s.prefix[0] = dal.ZoneHistory
	s.prefix[1] = dal.SubHistoryAuditItem

	return s, nil
}

func (s *auditItemStream) Close() error {
	return s.iter.Close()
}

func (s *auditItemStream) Read(auditSequence uint64) ([]*auditpb.AuditItem, error) {
	binary.BigEndian.PutUint64(s.prefix[2:], auditSequence)
	prefix := s.prefix[:]

	if s.hasLast && auditSequence <= s.lastSeq {
		s.valid = s.iter.SeekGE(prefix)
	}
	s.hasLast = true
	s.lastSeq = auditSequence

	for s.valid {
		key := s.iter.Key()
		if len(key) < len(prefix) {
			if bytes.Compare(key, prefix) < 0 {
				s.valid = s.iter.Next()

				continue
			}

			break
		}
		cmp := bytes.Compare(key[:len(prefix)], prefix)
		if cmp < 0 {
			s.valid = s.iter.Next()

			continue
		}
		if cmp > 0 {
			break
		}

		break
	}

	var items []*auditpb.AuditItem
	for s.valid && bytes.HasPrefix(s.iter.Key(), prefix) {
		value, err := s.iter.ValueAndErr()
		if err != nil {
			return nil, fmt.Errorf("reading audit item value: %w", err)
		}
		item := &auditpb.AuditItem{}
		if err := item.UnmarshalVT(value); err != nil {
			return nil, fmt.Errorf("unmarshaling audit item: %w", err)
		}
		items = append(items, item)
		s.valid = s.iter.Next()
	}

	if !s.valid {
		if err := s.iter.Error(); err != nil {
			return nil, fmt.Errorf("iterating audit items: %w", err)
		}
	}

	return items, nil
}
