package scratch

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
)

const (
	mutationSet = iota + 1
	mutationDelete
	mutationRange
	mutationUnboundedRange

	mutationHeader = 17
)

// Journal stages one write batch for a single-owner tree. It retains at
// most limit bytes of batched mutations and spools larger batches to disk.
// Reads keep seeing committed state during staging. A failed commit may
// leave partial updates and permanently invalidates the target tree.
type Journal struct {
	tree       *Tree
	dir        string
	limit      int
	memory     []byte
	key, value []byte
	active     bool
}

func NewJournal(tree *Tree, dir string, limit int) *Journal {
	return &Journal{tree: tree, dir: dir, limit: limit}
}

type Batch struct {
	journal   *Journal
	file      *os.File
	size      int
	err       error
	active    bool
	committed bool
	header    [mutationHeader]byte
}

func (j *Journal) NewBatch() *Batch {
	b := &Batch{journal: j}
	if j.active {
		b.err = errors.New("ordered scratch batch already active")

		return b
	}
	j.active, b.active = true, true

	return b
}

func (b *Batch) Set(key, value []byte) error {
	return b.stage(mutationSet, key, value)
}

func (b *Batch) Delete(key []byte) error {
	return b.stage(mutationDelete, key, nil)
}

func (b *Batch) DeleteRange(lower, upper []byte) error {
	if upper == nil {
		return b.stage(mutationUnboundedRange, lower, nil)
	}

	return b.stage(mutationRange, lower, upper)
}

func (b *Batch) Len() int { return b.size }

func (b *Batch) failure() error {
	switch {
	case b.err != nil:
		return b.err
	case !b.active || b.committed:
		return errors.New("ordered scratch batch is no longer writable")
	default:
		return b.journal.tree.check()
	}
}

func (b *Batch) stage(op byte, key, value []byte) error {
	if err := b.failure(); err != nil {
		return err
	}
	if uint64(len(key)) > math.MaxUint32 || uint64(len(value)) > math.MaxUint32 ||
		b.size > math.MaxInt-mutationHeader || len(key) > math.MaxInt-b.size-mutationHeader ||
		len(value) > math.MaxInt-b.size-mutationHeader-len(key) {
		b.err = errors.New("ordered scratch mutation is too large")

		return b.err
	}
	j := b.journal
	b.header[0] = op
	binary.LittleEndian.PutUint64(b.header[1:], uint64(len(key)))
	binary.LittleEndian.PutUint64(b.header[9:], uint64(len(value)))
	next := b.size + mutationHeader + len(key) + len(value)
	if b.file == nil && next <= j.limit {
		if cap(j.memory) < next {
			buffer := make([]byte, len(j.memory), min(j.limit, max(next, cap(j.memory)*2)))
			copy(buffer, j.memory)
			j.memory = buffer
		}
		j.memory = append(j.memory, b.header[:]...)
		j.memory = append(j.memory, key...)
		j.memory = append(j.memory, value...)
	} else {
		if err := b.stageOnDisk(key, value); err != nil {
			b.err = fmt.Errorf("staging ordered scratch batch: %w", err)

			return b.err
		}
	}
	b.size = next

	return nil
}

func (b *Batch) stageOnDisk(key, value []byte) error {
	j := b.journal
	if b.file == nil {
		file, err := os.CreateTemp(j.dir, "mutations-*")
		if err != nil {
			return err
		}
		b.file = file
		if _, err := file.Write(j.memory); err != nil {
			return err
		}
		j.memory = j.memory[:0]
	}
	for _, data := range [...][]byte{b.header[:], key, value} {
		if _, err := b.file.Write(data); err != nil {
			return err
		}
	}

	return nil
}

func (b *Batch) Commit() error {
	if err := b.failure(); err != nil {
		return err
	}
	var err error
	if b.file == nil {
		err = b.applyInline()
	} else {
		if _, seekErr := b.file.Seek(0, io.SeekStart); seekErr != nil {
			return seekErr
		}
		err = b.apply(bufio.NewReaderSize(b.file, 32<<10))
	}
	if err != nil {
		b.err = fmt.Errorf("applying ordered scratch batch: %w", err)
		b.journal.tree.invalid = b.err

		return b.err
	}

	b.committed = true

	return nil
}

func (b *Batch) applyInline() error {
	// Memory records are already encoded in write order. Point directly
	// at the staged key and value instead of allocating a second copy.
	for data := b.journal.memory; len(data) != 0; {
		if len(data) < mutationHeader {
			return io.ErrUnexpectedEOF
		}
		op := data[0]
		keyLen, valueLen, err := mutationLengths(data[:mutationHeader], len(data)-mutationHeader)
		if err != nil {
			return err
		}
		data = data[mutationHeader:]
		if err := b.applyMutation(op, data[:keyLen], data[keyLen:keyLen+valueLen]); err != nil {
			return err
		}
		data = data[keyLen+valueLen:]
	}

	return nil
}

func mutationLengths(header []byte, remaining int) (int, int, error) {
	if remaining < 0 {
		return 0, 0, io.ErrUnexpectedEOF
	}
	available := uint64(remaining)
	keyLen, valueLen := binary.LittleEndian.Uint64(header[1:]), binary.LittleEndian.Uint64(header[9:])
	if keyLen > available || valueLen > available-keyLen {
		return 0, 0, io.ErrUnexpectedEOF
	}

	return int(keyLen), int(valueLen), nil // #nosec G115 -- Both lengths are bounded by remaining int bytes.
}

func (b *Batch) apply(reader io.Reader) error {
	j := b.journal
	for remaining := b.size; remaining != 0; {
		if remaining < mutationHeader {
			return io.ErrUnexpectedEOF
		}
		if _, err := io.ReadFull(reader, b.header[:]); err != nil {
			return err
		}
		remaining -= mutationHeader
		k, v, err := mutationLengths(b.header[:], remaining)
		if err != nil {
			return err
		}
		remaining -= k + v
		j.key, err = readMutationBytes(reader, j.key, k)
		if err != nil {
			return err
		}
		j.value, err = readMutationBytes(reader, j.value, v)
		if err != nil {
			return err
		}
		if err := b.applyMutation(b.header[0], j.key, j.value); err != nil {
			return err
		}
	}

	return nil
}

func (b *Batch) applyMutation(op byte, key, value []byte) error {
	tree := b.journal.tree
	switch op {
	case mutationSet:
		return tree.Set(key, value)
	case mutationDelete:
		return tree.Delete(key)
	case mutationRange:
		if value == nil {
			value = []byte{}
		}

		return tree.DeleteRange(key, value)
	case mutationUnboundedRange:
		return tree.DeleteRange(key, nil)
	default:
		return fmt.Errorf("invalid ordered scratch mutation %d", op)
	}
}

func readMutationBytes(reader io.Reader, dst []byte, size int) ([]byte, error) {
	if cap(dst) < size {
		dst = make([]byte, size)
	}
	dst = dst[:size]
	_, err := io.ReadFull(reader, dst)

	return dst, err
}

func (b *Batch) Close() error {
	if !b.active {
		return nil
	}
	b.active = false
	b.journal.active = false
	b.journal.memory = b.journal.memory[:0]
	if b.file == nil {
		return nil
	}

	return errors.Join(b.file.Close(), os.Remove(b.file.Name()))
}
