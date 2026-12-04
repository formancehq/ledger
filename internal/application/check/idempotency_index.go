package check

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
)

const (
	frozenKeyBytes    = 24
	frozenRecordBytes = frozenKeyBytes + 16 // key, payload offset, payload length
)

// frozenOutcomeIndex is a sorted fixed-width directory followed by variable
// protobuf outcomes. The pinned store already provides the directory order.
// Binary search reads one slot at a time. Only the 257 prefix positions are
// indexed in memory; no structure grows with the directory.
type frozenOutcomeIndex struct {
	file     *os.File
	build    *bufio.Writer
	lastKey  [frozenKeyBytes]byte
	fences   [257]int64
	count    int64
	tail     int64
	maxValue int
}

func openFrozenOutcomeIndex() (*frozenOutcomeIndex, error) {
	file, err := os.CreateTemp("", "checker-idempotency-*")
	if err != nil {
		return nil, fmt.Errorf("creating idempotency scratch index: %w", err)
	}

	return &frozenOutcomeIndex{file: file, build: bufio.NewWriterSize(file, 64<<10)}, nil
}

func (s *frozenOutcomeIndex) appendKey(key [frozenKeyBytes]byte) error {
	if s.build == nil {
		return errors.New("idempotency scratch directory already sealed")
	}
	if s.count > 0 && bytes.Compare(s.lastKey[:], key[:]) >= 0 {
		return errors.New("idempotency scratch keys are not strictly ordered")
	}
	if s.count >= math.MaxInt64/frozenRecordBytes {
		return errors.New("idempotency scratch directory is too large")
	}
	var row [frozenRecordBytes]byte
	copy(row[:], key[:])
	if _, err := s.build.Write(row[:]); err != nil {
		return err
	}
	s.count++
	s.fences[int(key[0])+1]++
	s.lastKey = key

	return nil
}

func (s *frozenOutcomeIndex) seal() error {
	if err := s.build.Flush(); err != nil {
		return fmt.Errorf("flushing idempotency scratch directory: %w", err)
	}
	s.build = nil
	s.tail = s.count * frozenRecordBytes
	for i := 1; i < len(s.fences); i++ {
		s.fences[i] += s.fences[i-1]
	}

	return nil
}

// find returns the slot offset (negative on a miss).
func (s *frozenOutcomeIndex) find(key [frozenKeyBytes]byte) (int64, error) {
	var row [frozenRecordBytes]byte
	bucket := int(key[0])
	for lo, hi := s.fences[bucket], s.fences[bucket+1]; lo < hi; {
		mid := lo + (hi-lo)/2
		slot := mid * frozenRecordBytes
		if _, err := s.file.ReadAt(row[:], slot); err != nil {
			return -1, err
		}
		switch cmp := bytes.Compare(row[:frozenKeyBytes], key[:]); {
		case cmp < 0:
			lo = mid + 1
		case cmp > 0:
			hi = mid
		default:
			return slot, nil
		}
	}

	return -1, nil
}

func (s *frozenOutcomeIndex) put(slot int64, value []byte) error {
	if slot < 0 || slot%frozenRecordBytes != 0 || slot/frozenRecordBytes >= s.count {
		return errors.New("invalid idempotency scratch directory slot")
	}
	if len(value) == 0 || int64(len(value)) > math.MaxInt64-s.tail {
		return errors.New("invalid idempotency scratch outcome size")
	}
	if _, err := s.file.WriteAt(value, s.tail); err != nil {
		return err
	}
	var pointer [16]byte
	binary.BigEndian.PutUint64(pointer[:8], uint64(s.tail)) // #nosec G115 -- The append offset is nonnegative and checked above.
	binary.BigEndian.PutUint64(pointer[8:], uint64(len(value)))
	if _, err := s.file.WriteAt(pointer[:], slot+frozenKeyBytes); err != nil {
		return err
	}
	s.tail += int64(len(value))
	s.maxValue = max(s.maxValue, len(value))

	return nil
}

func (s *frozenOutcomeIndex) readValue(offset, length uint64) ([]byte, error) {
	if offset == 0 && length == 0 {
		return nil, nil
	}
	indexEnd := uint64(s.count * frozenRecordBytes)                                                               // #nosec G115 -- Only positive, checked counts enter the directory.
	tail := uint64(s.tail)                                                                                        // #nosec G115 -- The append offset starts at indexEnd and only grows with checked writes.
	if offset < indexEnd || offset > tail || length == 0 || length > tail-offset || length > uint64(s.maxValue) { // #nosec G115 -- maxValue is a maximum of slice lengths.
		return nil, errors.New("invalid idempotency scratch outcome pointer")
	}
	value := make([]byte, int(length))                             // #nosec G115 -- Bounded by an actual slice length.
	if _, err := s.file.ReadAt(value, int64(offset)); err != nil { // #nosec G115 -- Bounded by the signed file size.
		return nil, err
	}

	return value, nil
}

// frozenOutcomeScan consumes the directory in the same order as the primary
// snapshot. Only the audit's randomly ordered updates need binary searches.
type frozenOutcomeScan struct {
	index *frozenOutcomeIndex
	keys  *bufio.Reader
}

func (s *frozenOutcomeScan) checkEOF() error {
	if _, err := s.keys.Peek(1); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}

		return err
	}

	return errors.New("idempotency scratch scan has surplus keys")
}

func (s *frozenOutcomeIndex) scan() *frozenOutcomeScan {
	section := io.NewSectionReader(s.file, 0, s.count*frozenRecordBytes)

	return &frozenOutcomeScan{index: s, keys: bufio.NewReaderSize(section, 64<<10)}
}

func (s *frozenOutcomeScan) next(key [frozenKeyBytes]byte) ([]byte, error) {
	var row [frozenRecordBytes]byte
	if _, err := io.ReadFull(s.keys, row[:]); err != nil {
		return nil, fmt.Errorf("reading expected idempotency key: %w", err)
	}
	if !bytes.Equal(row[:frozenKeyBytes], key[:]) {
		return nil, errors.New("idempotency scratch scan does not match the pinned key order")
	}
	offset := binary.BigEndian.Uint64(row[frozenKeyBytes:])
	length := binary.BigEndian.Uint64(row[frozenKeyBytes+8:])

	return s.index.readValue(offset, length)
}

func (s *frozenOutcomeIndex) Close() error {
	return errors.Join(s.file.Close(), os.Remove(s.file.Name()))
}
