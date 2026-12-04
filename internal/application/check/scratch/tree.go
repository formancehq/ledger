package scratch

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
)

const nodeSize = 41

// Tree is a disposable, single-owner ordered index. Links and heights live
// on disk in an AVL tree; the process keeps only the root, reusable I/O
// buffers and a search path. Even a full int64-sized file cannot contain
// enough nodes for an AVL height of 92. Payloads are stored out of line.
type Tree struct {
	invalid      error
	revision     uint64
	pages        []page
	ctx          context.Context
	file         *os.File
	root, end    int64
	free         int64
	header       [nodeSize]byte
	key          []byte
	insertBuffer []byte
}

type node struct {
	left, right, key, value int64
	keyLen, valueLen        uint32
	height                  uint8
}

func Open(ctx context.Context, dir string) (*Tree, error) {
	return OpenWithCache(ctx, dir, defaultPageCount*(pageSize+16))
}

// OpenWithCache uses at most cacheBytes for resident file pages and their tags.
func OpenWithCache(ctx context.Context, dir string, cacheBytes int) (*Tree, error) {
	pages := cacheBytes / (pageSize + 16)
	if pages < 1 {
		return nil, errors.New("ordered scratch cache must hold at least one page")
	}
	file, err := os.CreateTemp(dir, "ordered-*")
	if err != nil {
		return nil, err
	}
	// Zero is the null link.
	return &Tree{ctx: ctx, file: file, end: 1, pages: make([]page, pages)}, nil
}

// ReleaseWriteMemory drops the write-phase cache and its buffers. The tree
// writes through to disk, so this does not change any rows. Subsequent
// comparisons can warm a smaller cache without keeping the old pages alive.
func (t *Tree) ReleaseWriteMemory(cacheBytes int) {
	pages := min(len(t.pages), max(1, cacheBytes/(pageSize+16)))
	t.pages = make([]page, pages)
	t.key, t.insertBuffer = nil, nil
}

func (t *Tree) check() error {
	if t.invalid != nil {
		return t.invalid
	}

	return t.ctx.Err()
}

func (t *Tree) Close() error {
	return errors.Join(t.file.Close(), os.Remove(t.file.Name()))
}

func (t *Tree) append(data []byte) (int64, error) {
	at := t.end
	if int64(len(data)) > math.MaxInt64-at {
		return 0, errors.New("ordered scratch file is full")
	}
	if len(data) > 0 {
		if err := t.write(at, data); err != nil {
			return 0, err
		}
	}
	t.end += int64(len(data))

	return at, nil
}

func (t *Tree) read(at int64, dst []byte) error {
	if at < 1 || at > t.end || int64(len(dst)) > t.end-at {
		return io.ErrUnexpectedEOF
	}
	if len(dst) == 0 {
		return nil
	}

	return t.readPages(at, dst)
}

func (t *Tree) load(at int64) (node, error) {
	if at == 0 {
		return node{}, nil
	}
	b := t.header[:]
	if err := t.read(at, b); err != nil {
		return node{}, err
	}
	left, right := binary.LittleEndian.Uint64(b), binary.LittleEndian.Uint64(b[8:])
	key, value := binary.LittleEndian.Uint64(b[16:]), binary.LittleEndian.Uint64(b[24:])
	if max(left, right, key, value) > math.MaxInt64 {
		return node{}, errors.New("invalid ordered scratch offset")
	}

	return node{
		left:     int64(left),  // #nosec G115 -- checked above.
		right:    int64(right), // #nosec G115 -- checked above.
		key:      int64(key),   // #nosec G115 -- checked above.
		value:    int64(value), // #nosec G115 -- checked above.
		keyLen:   binary.LittleEndian.Uint32(b[32:]),
		valueLen: binary.LittleEndian.Uint32(b[36:]),
		height:   b[40],
	}, nil
}

func encodeNode(b []byte, n node) error {
	if min(n.left, n.right, n.key, n.value) < 0 {
		return errors.New("negative ordered scratch offset")
	}
	binary.LittleEndian.PutUint64(b, uint64(n.left))       // #nosec G115 -- nonnegative offsets checked above.
	binary.LittleEndian.PutUint64(b[8:], uint64(n.right))  // #nosec G115 -- nonnegative offsets checked above.
	binary.LittleEndian.PutUint64(b[16:], uint64(n.key))   // #nosec G115 -- nonnegative offsets checked above.
	binary.LittleEndian.PutUint64(b[24:], uint64(n.value)) // #nosec G115 -- nonnegative offsets checked above.
	binary.LittleEndian.PutUint32(b[32:], n.keyLen)
	binary.LittleEndian.PutUint32(b[36:], n.valueLen)
	b[40] = n.height

	return nil
}

func (t *Tree) save(at int64, n node) error {
	b := t.header[:]
	if err := encodeNode(b, n); err != nil {
		return err
	}

	return t.write(at, b)
}

func (t *Tree) readKey(n node) error {
	if cap(t.key) < int(n.keyLen) {
		t.key = make([]byte, n.keyLen)
	}
	t.key = t.key[:n.keyLen]

	return t.read(n.key, t.key)
}

// Has checks presence without loading the value.
func (t *Tree) Has(key []byte) (bool, error) {
	n, err := t.find(key, exact, nil)

	return n.height != 0 && err == nil, err
}

func (t *Tree) Get(key []byte) ([]byte, bool, error) {
	return t.GetInto(key, nil)
}

// GetInto uses dst as reusable storage for the returned value. It grows dst
// only if the value exceeds its capacity.
func (t *Tree) GetInto(key, dst []byte) ([]byte, bool, error) {
	n, err := t.find(key, exact, nil)
	if err != nil || n.height == 0 {
		return nil, false, err
	}
	value := dst
	if cap(value) < int(n.valueLen) {
		value = make([]byte, n.valueLen)
	}
	value = value[:n.valueLen]
	if err := t.read(n.value, value); err != nil {
		return nil, false, err
	}

	return value, true, nil
}

func (t *Tree) Set(key, value []byte) error {
	if err := t.check(); err != nil {
		return err
	}
	if uint64(len(key)) > math.MaxUint32 || uint64(len(value)) > math.MaxUint32 {
		return errors.New("ordered scratch row is too large")
	}
	keyLen, valueLen := uint32(len(key)), uint32(len(value)) // #nosec G115 -- checked above.
	t.revision++
	root, _, err := t.set(t.root, key, value, keyLen, valueLen)
	if err == nil {
		t.root = root
	}

	return err
}

func (t *Tree) set(at int64, key, value []byte, keyLen, valueLen uint32) (int64, uint8, error) {
	if at == 0 {
		return t.insert(key, value, keyLen, valueLen)
	}
	n, err := t.load(at)
	if err != nil {
		return 0, 0, err
	}
	if err := t.readKey(n); err != nil {
		return 0, 0, err
	}
	order := bytes.Compare(key, t.key)
	if order == 0 {
		if len(value) == int(n.valueLen) {
			if len(value) != 0 {
				err = t.write(n.value, value)
			}

			return at, n.height, err
		}
		pos, err := t.append(value)
		if err != nil {
			return 0, 0, err
		}
		n.value, n.valueLen = pos, valueLen

		return at, n.height, t.save(at, n)
	}

	link := &n.left
	if order > 0 {
		link = &n.right
	}
	old, err := t.load(*link)
	if err != nil {
		return 0, 0, err
	}
	next, height, err := t.set(*link, key, value, keyLen, valueLen)
	if err != nil {
		return 0, 0, err
	}
	if next == *link && height == old.height {
		return at, n.height, nil
	}
	*link = next

	return t.balance(at, n)
}

func (t *Tree) insert(key, value []byte, keyLen, valueLen uint32) (int64, uint8, error) {
	// Write the common bounded row in one operation. This also avoids a
	// separate initial write of the node header for a new allocation.
	const maxContiguousRow = 64 << 10
	if uint64(keyLen)+uint64(valueLen)+nodeSize <= maxContiguousRow {
		return t.insertSmall(key, value, keyLen, valueLen)
	}

	keyAt, err := t.append(key)
	if err != nil {
		return 0, 0, err
	}
	valueAt, err := t.append(value)
	if err != nil {
		return 0, 0, err
	}
	at := t.free
	if at != 0 {
		free, err := t.load(at)
		if err != nil {
			return 0, 0, err
		}
		t.free = free.left
	} else {
		var blank [nodeSize]byte
		at, err = t.append(blank[:])
		if err != nil {
			return 0, 0, err
		}
	}

	return at, 1, t.save(at, node{key: keyAt, value: valueAt, keyLen: keyLen, valueLen: valueLen, height: 1})
}

func (t *Tree) insertSmall(key, value []byte, keyLen, valueLen uint32) (int64, uint8, error) {
	size := len(key) + len(value)
	if t.end > math.MaxInt64-int64(size+nodeSize) {
		return 0, 0, errors.New("ordered scratch file is full")
	}
	at := t.end + int64(size)
	n := node{key: t.end, value: t.end + int64(len(key)), keyLen: keyLen, valueLen: valueLen, height: 1}
	t.insertBuffer = append(t.insertBuffer[:0], key...)
	t.insertBuffer = append(t.insertBuffer, value...)
	if t.free == 0 {
		var raw [nodeSize]byte
		if err := encodeNode(raw[:], n); err != nil {
			return 0, 0, err
		}
		t.insertBuffer = append(t.insertBuffer, raw[:]...)
		_, err := t.append(t.insertBuffer)

		return at, 1, err
	}
	at = t.free
	freed, err := t.load(at)
	if err != nil {
		return 0, 0, err
	}
	if _, err := t.append(t.insertBuffer); err != nil {
		return 0, 0, err
	}
	t.free = freed.left

	return at, 1, t.save(at, n)
}

func (t *Tree) Delete(key []byte) error {
	if err := t.check(); err != nil {
		return err
	}
	t.revision++
	root, _, err := t.remove(t.root, key)
	if err == nil {
		t.root = root
	}

	return err
}

func (t *Tree) remove(at int64, key []byte) (int64, uint8, error) {
	if at == 0 {
		return 0, 0, nil
	}
	n, err := t.load(at)
	if err != nil {
		return 0, 0, err
	}
	if err := t.readKey(n); err != nil {
		return 0, 0, err
	}
	order := bytes.Compare(key, t.key)
	if order == 0 {
		if n.left == 0 || n.right == 0 {
			child := max(n.left, n.right)
			c, err := t.load(child)
			if err != nil {
				return 0, 0, err
			}

			return child, c.height, t.recycle(at)
		}
		right, successor, err := t.popFirst(n.right)
		if err != nil {
			return 0, 0, err
		}
		n.right = right
		n.key, n.keyLen = successor.key, successor.keyLen
		n.value, n.valueLen = successor.value, successor.valueLen

		return t.balance(at, n)
	}
	link := &n.left
	if order > 0 {
		link = &n.right
	}
	old, err := t.load(*link)
	if err != nil {
		return 0, 0, err
	}
	next, height, err := t.remove(*link, key)
	if err != nil {
		return 0, 0, err
	}
	if next == *link && height == old.height {
		return at, n.height, nil
	}
	*link = next

	return t.balance(at, n)
}

func (t *Tree) recycle(at int64) error {
	if err := t.save(at, node{left: t.free}); err != nil {
		return err
	}
	t.free = at

	return nil
}

func (t *Tree) popFirst(at int64) (int64, node, error) {
	n, err := t.load(at)
	if err != nil {
		return 0, node{}, err
	}
	if n.left == 0 {
		return n.right, n, t.recycle(at)
	}
	left, first, err := t.popFirst(n.left)
	if err != nil {
		return 0, node{}, err
	}
	n.left = left
	root, _, err := t.balance(at, n)

	return root, first, err
}

func (t *Tree) balance(at int64, n node) (int64, uint8, error) {
	l, err := t.load(n.left)
	if err != nil {
		return 0, 0, err
	}
	r, err := t.load(n.right)
	if err != nil {
		return 0, 0, err
	}
	switch {
	case int(l.height)-int(r.height) > 1:
		return t.rotate(at, n, n.left, l, r.height, true)
	case int(r.height)-int(l.height) > 1:
		return t.rotate(at, n, n.right, r, l.height, false)
	default:
		n.height = max(l.height, r.height) + 1

		return at, n.height, t.save(at, n)
	}
}

// rotate moves the heavier child to the root, first bringing its inner
// grandchild to the top when that subtree is taller than the outer one.
func (t *Tree) rotate(at int64, n node, heavyAt int64, heavy node, lightHeight uint8, leftHeavy bool) (int64, uint8, error) {
	innerAt, outerAt := heavy.right, heavy.left
	if !leftHeavy {
		innerAt, outerAt = heavy.left, heavy.right
	}
	inner, err := t.load(innerAt)
	if err != nil {
		return 0, 0, err
	}
	outer, err := t.load(outerAt)
	if err != nil {
		return 0, 0, err
	}
	if inner.height > outer.height {
		a, err := t.load(inner.left)
		if err != nil {
			return 0, 0, err
		}
		b, err := t.load(inner.right)
		if err != nil {
			return 0, 0, err
		}
		if leftHeavy {
			heavy.right, n.left = inner.left, inner.right
			heavy.height, n.height = max(outer.height, a.height)+1, max(lightHeight, b.height)+1
			inner.left, inner.right = heavyAt, at
		} else {
			n.right, heavy.left = inner.left, inner.right
			n.height, heavy.height = max(lightHeight, a.height)+1, max(outer.height, b.height)+1
			inner.left, inner.right = at, heavyAt
		}
		inner.height = max(n.height, heavy.height) + 1

		return innerAt, inner.height, errors.Join(t.save(at, n), t.save(heavyAt, heavy), t.save(innerAt, inner))
	}
	if leftHeavy {
		n.left, heavy.right = innerAt, at
	} else {
		n.right, heavy.left = innerAt, at
	}
	n.height = max(lightHeight, inner.height) + 1
	heavy.height = max(outer.height, n.height) + 1

	return heavyAt, heavy.height, errors.Join(t.save(at, n), t.save(heavyAt, heavy))
}
