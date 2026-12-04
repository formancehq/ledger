package scratch

import (
	"bytes"
	"errors"
)

type search uint8

const (
	exact search = iota
	atLeast
	greater
	less
	first
)

// A valid AVL cannot reach this height within the maximum file size.
type successorPath struct {
	stack [92]int64
	size  int
}

func (p *successorPath) push(at int64) error {
	if p == nil {
		return nil
	}
	if p.size == len(p.stack) {
		return errors.New("invalid ordered scratch tree depth")
	}
	p.stack[p.size] = at
	p.size++

	return nil
}

func (p *successorPath) pop() int64 {
	if p.size == 0 {
		return 0
	}
	p.size--

	return p.stack[p.size]
}

func (t *Tree) find(key []byte, mode search, path *successorPath) (node, error) {
	if err := t.check(); err != nil {
		return node{}, err
	}
	var found node
	for at, depth := t.root, 0; at != 0; depth++ {
		if depth == len((successorPath{}).stack) {
			return node{}, errors.New("invalid ordered scratch tree depth")
		}
		n, err := t.load(at)
		if err != nil {
			return node{}, err
		}
		cmp := 1
		if mode != first {
			if err := t.readKey(n); err != nil {
				return node{}, err
			}
			cmp = bytes.Compare(t.key, key)
		}
		switch {
		case cmp == 0 && (mode == exact || mode == atLeast):
			return n, nil
		case cmp < 0 && mode == less:
			found = n
			at = n.right
		case mode == first || (cmp > 0 && (mode == atLeast || mode == greater)):
			if err := path.push(at); err != nil {
				return node{}, err
			}
			found = n
			at = n.left
		case cmp > 0 || (cmp == 0 && mode == less):
			at = n.left
		default:
			at = n.right
		}
	}
	if found.height != 0 && path != nil {
		// The last candidate itself is the current row, not a successor.
		path.pop()
	}

	return found, nil
}

// Iterator uses live reads: the next step sees rows strictly after the last
// returned key, even if a caller removed that row and reused its node.
// Without intervening writes an in-order scan visits each node only once.
type Iterator struct {
	tree                     *Tree
	lower, upper, key, value []byte
	path                     successorPath
	current                  node
	revision                 uint64
	resumeByKey              bool
	err                      error
}

func (t *Tree) Iter(lower, upper []byte) *Iterator {
	return &Iterator{tree: t, lower: bytes.Clone(lower), upper: bytes.Clone(upper)}
}

func (t *Tree) DeleteRange(lower, upper []byte) error {
	iter := t.Iter(lower, upper)
	for ok := iter.First(); ok; ok = iter.Next() {
		if err := t.Delete(iter.Key()); err != nil {
			return err
		}
	}

	return iter.Error()
}

func (i *Iterator) seek(key []byte, mode search) bool {
	i.current = node{}
	if i.err != nil {
		return false
	}
	i.path.size = 0
	i.resumeByKey = mode == less
	i.revision = i.tree.revision
	var path *successorPath
	if !i.resumeByKey {
		path = &i.path
	}
	n, err := i.tree.find(key, mode, path)

	return i.position(n, err)
}

func (i *Iterator) position(n node, err error) bool {
	i.current = node{}
	if err != nil {
		i.err = err
	}
	if err != nil || n.height == 0 {
		return false
	}
	if err := i.tree.readKey(n); err != nil {
		i.err = err

		return false
	}
	k := i.tree.key
	if (i.lower != nil && bytes.Compare(k, i.lower) < 0) || (i.upper != nil && bytes.Compare(k, i.upper) >= 0) {
		return false
	}
	i.key = append(i.key[:0], k...)
	i.current = n

	return true
}

func (i *Iterator) First() bool {
	if i.lower == nil {
		return i.seek(nil, first)
	}

	return i.seek(i.lower, atLeast)
}

func (i *Iterator) SeekGE(key []byte) bool {
	if i.lower != nil && bytes.Compare(key, i.lower) < 0 {
		key = i.lower
	}

	return i.seek(key, atLeast)
}

func (i *Iterator) SeekLT(key []byte) bool {
	if i.upper != nil && bytes.Compare(key, i.upper) > 0 {
		key = i.upper
	}

	return i.seek(key, less)
}

func (i *Iterator) Next() bool {
	if i.err != nil || i.current.height == 0 {
		return false
	}
	if i.resumeByKey || i.revision != i.tree.revision {
		return i.seek(i.key, greater)
	}
	if err := i.tree.check(); err != nil {
		return i.position(node{}, err)
	}
	if i.current.right == 0 {
		n, err := i.tree.load(i.path.pop())

		return i.position(n, err)
	}
	for at := i.current.right; ; {
		n, err := i.tree.load(at)
		if err != nil || n.left == 0 {
			return i.position(n, err)
		}
		if err := i.path.push(at); err != nil {
			return i.position(node{}, err)
		}
		at = n.left
	}
}

func (i *Iterator) Key() []byte { return i.key }

func (i *Iterator) ValueAndErr() ([]byte, error) {
	if i.err != nil {
		return nil, i.err
	}
	if err := i.tree.check(); err != nil {
		i.err = err

		return nil, err
	}
	if cap(i.value) < int(i.current.valueLen) {
		i.value = make([]byte, i.current.valueLen)
	}
	i.value = i.value[:i.current.valueLen]
	i.err = i.tree.read(i.current.value, i.value)

	return i.value, i.err
}

func (i *Iterator) Error() error { return i.err }
func (i *Iterator) Close() error { return i.err }
