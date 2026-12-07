package check

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"os"
	"slices"
)

const (
	pointSlotSize = 16
	pointHeader   = 8
	pointMinSlots = 1024
)

// pointIndex is a disposable hash table for exact lookups. Its directory has
// fixed-size slots and lives entirely on disk. A slot points into an
// record file containing the full key and value. Updates of the same size
// overwrite the payload in place; other writes append. Resizing rehashes one
// slot at a time; it never holds a table of keys in memory.
type pointIndex struct {
	dir      string
	ctx      context.Context
	table    *os.File
	records  *os.File
	seed     maphash.Seed
	slots    int64
	count    int64
	end      int64
	maxValue uint32
	keyBuf   []byte
	record   []byte
}

func openPointIndex(ctx context.Context, dir string) (*pointIndex, error) {
	records, err := os.CreateTemp(dir, "points-data-*")
	if err != nil {
		return nil, err
	}
	table, err := newPointTable(dir, pointMinSlots)
	if err != nil {
		return nil, errors.Join(err, records.Close(), os.Remove(records.Name()))
	}

	return &pointIndex{dir: dir, ctx: ctx, table: table, records: records, seed: maphash.MakeSeed(), slots: pointMinSlots}, nil
}

func newPointTable(dir string, slots int64) (*os.File, error) {
	file, err := os.CreateTemp(dir, "points-table-*")
	if err != nil {
		return nil, err
	}
	if err := file.Truncate(slots * pointSlotSize); err != nil {
		return nil, errors.Join(err, file.Close(), os.Remove(file.Name()))
	}

	return file, nil
}

func (s *pointIndex) Close() error {
	return errors.Join(s.table.Close(), s.records.Close())
}

type pointLocation struct {
	slot    int64
	valueAt int64
	size    uint32
	found   bool
}

func (s *pointIndex) find(key []byte, hash uint64) (pointLocation, error) {
	var row [pointSlotSize]byte
	for slot, n := firstPointSlot(s.slots, hash), int64(0); n < s.slots; n++ {
		if _, err := s.table.ReadAt(row[:], slot*pointSlotSize); err != nil {
			return pointLocation{}, err
		}
		address := binary.BigEndian.Uint64(row[8:])
		if address == 0 {
			return pointLocation{slot: slot}, nil
		}
		if binary.BigEndian.Uint64(row[:8]) == hash {
			at, size, found, err := s.match(address-1, key)
			if err != nil || found {
				return pointLocation{slot: slot, valueAt: at, size: size, found: found}, err
			}
		}
		slot = (slot + 1) & (s.slots - 1)
	}

	return pointLocation{}, errors.New("point index has no free slot")
}

func firstPointSlot(slots int64, hash uint64) int64 {
	return int64(hash & uint64(slots-1)) // #nosec G115 -- A positive signed power of two bounds the resulting slot.
}

func (s *pointIndex) match(address uint64, key []byte) (int64, uint32, bool, error) {
	if s.end < pointHeader || address > uint64(s.end-pointHeader) { // #nosec G115 -- The append offset is nonnegative.
		return 0, 0, false, errors.New("invalid point index record address")
	}
	at := int64(address) // #nosec G115 -- Bounded by the signed file size.
	var header [pointHeader]byte
	if _, err := s.records.ReadAt(header[:], at); err != nil {
		return 0, 0, false, err
	}
	keySize := binary.BigEndian.Uint32(header[:4])
	size := binary.BigEndian.Uint32(header[4:])
	if int64(size)+int64(keySize) > s.end-at-pointHeader || size > s.maxValue {
		return 0, 0, false, errors.New("invalid point index record size")
	}
	if int64(keySize) != int64(len(key)) {
		return 0, 0, false, nil
	}
	s.keyBuf = slices.Grow(s.keyBuf[:0], len(key))[:len(key)]
	if _, err := s.records.ReadAt(s.keyBuf, at+pointHeader); err != nil {
		return 0, 0, false, err
	}

	return at + pointHeader + int64(keySize), size, bytes.Equal(s.keyBuf, key), nil
}

func (s *pointIndex) get(key []byte) ([]byte, bool, error) {
	location, err := s.find(key, maphash.Bytes(s.seed, key))
	if err != nil || !location.found {
		return nil, false, err
	}
	value := make([]byte, location.size)
	if len(value) != 0 {
		if _, err := s.records.ReadAt(value, location.valueAt); err != nil {
			return nil, false, err
		}
	}

	return value, true, nil
}

func (s *pointIndex) put(key, value []byte) error {
	return s.putHashed(key, value, maphash.Bytes(s.seed, key))
}

func (s *pointIndex) putHashed(key, value []byte, hash uint64) error {
	if len(key) == 0 || uint64(len(key)) > math.MaxUint32 || uint64(len(value)) > math.MaxUint32 {
		return errors.New("invalid point index key or value length")
	}
	recordSize := pointHeader + int64(len(key)) + int64(len(value))
	if recordSize > math.MaxInt64-s.end {
		return errors.New("point index record file is too large")
	}
	location, err := s.find(key, hash)
	if err != nil {
		return err
	}
	if location.found && int64(location.size) == int64(len(value)) {
		if len(value) == 0 {
			return nil
		}
		_, err := s.records.WriteAt(value, location.valueAt)

		return err
	}
	if !location.found && s.count >= s.slots/2 {
		if err := s.grow(); err != nil {
			return err
		}
		location, err = s.find(key, hash)
		if err != nil {
			return err
		}
	}
	var recordHeader [pointHeader]byte
	keySize := uint32(len(key))     // #nosec G115 -- The lengths were checked above.
	valueSize := uint32(len(value)) // #nosec G115 -- The lengths were checked above.
	binary.BigEndian.PutUint32(recordHeader[:4], keySize)
	binary.BigEndian.PutUint32(recordHeader[4:], valueSize)
	s.record = append(s.record[:0], recordHeader[:]...)
	s.record = append(s.record, key...)
	s.record = append(s.record, value...)
	if _, err := s.records.WriteAt(s.record, s.end); err != nil {
		return err
	}

	var row [pointSlotSize]byte
	binary.BigEndian.PutUint64(row[:8], hash)
	binary.BigEndian.PutUint64(row[8:], uint64(s.end)+1) // #nosec G115 -- The append offset is nonnegative and below MaxInt64.
	if _, err := s.table.WriteAt(row[:], location.slot*pointSlotSize); err != nil {
		return err
	}
	s.end, s.maxValue = s.end+recordSize, max(s.maxValue, valueSize)
	if !location.found {
		s.count++
	}

	return nil
}

func (s *pointIndex) grow() (retErr error) {
	if s.slots > math.MaxInt64/pointSlotSize/2 {
		return errors.New("point index directory is too large")
	}
	slots := s.slots * 2
	table, err := newPointTable(s.dir, slots)
	if err != nil {
		return err
	}
	defer func() {
		if s.table != table {
			retErr = errors.Join(retErr, table.Close(), os.Remove(table.Name()))
		}
	}()
	if err := rehashPointSlots(s.ctx, s.table, s.slots, table, slots); err != nil {
		return fmt.Errorf("resizing point index: %w", err)
	}
	old := s.table
	s.table, s.slots = table, slots

	return errors.Join(old.Close(), os.Remove(old.Name()))
}

func rehashPointSlots(ctx context.Context, old *os.File, oldSlots int64, table *os.File, slots int64) error {
	reader := bufio.NewReaderSize(io.NewSectionReader(old, 0, oldSlots*pointSlotSize), 64<<10)
	var row, probe [pointSlotSize]byte
	for i := range oldSlots {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if _, err := io.ReadFull(reader, row[:]); err != nil {
			return err
		}
		if binary.BigEndian.Uint64(row[8:]) == 0 {
			continue
		}
		for slot, n := firstPointSlot(slots, binary.BigEndian.Uint64(row[:8])), int64(0); ; slot, n = (slot+1)&(slots-1), n+1 {
			if n == slots {
				return errors.New("resized point index has no free slot")
			}
			at := slot * pointSlotSize
			if _, err := table.ReadAt(probe[:], at); err != nil {
				return err
			}
			if binary.BigEndian.Uint64(probe[8:]) == 0 {
				if _, err := table.WriteAt(row[:], at); err != nil {
					return err
				}

				break
			}
		}
	}

	return nil
}
