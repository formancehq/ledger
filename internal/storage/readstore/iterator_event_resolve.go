package readstore

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// EventResolveIterator reads a metadata, exists, or account-by-asset range at a
// pinned raft sequence, yielding — in key order — every group whose latest
// event at or below the pin is an ADD (see event_keys.go).
//
// Events of one group are key-adjacent and seq-ascending, so resolution is a
// single forward pass: within a group, the last event with seq <= pin
// decides; events above the pin are invisible to this reader by
// construction. Dead groups (DEL or nothing at the pin) are skipped whole.
//
// Two shapes share the implementation:
//
//   - point form (NewEventResolveIterator): the prefix runs through the
//     encoded value or nullFlag, so a group IS an entity and Current()
//     yields it directly. NewAccountAssetResolveIterator is the point form
//     over account-by-asset cells: a group is account\x00color, and an
//     account is yielded once when any of its cells is live. The absolute Seek contract
//     (iterator-seek-contract.md) holds: a seek positions at the first event
//     key of the first group whose entity >= target and resolves forward.
//   - range form (NewEventResolveRangeIterator): the bounds span several
//     values under a shared prefix, a group is (encodedValue, entity), and
//     Current() yields the entity by stripping the fixed-width value
//     (emitOffset). Entities are NOT emitted in entity order — the caller
//     must materialize + sort, and Seek fails loudly, mirroring
//     RangeIterator.
//
// TODO(EN-1748): add a seekFloor exhaustion cache before this leaf serves
// hot query paths.
type EventResolveIterator struct {
	iter          *pebble.Iterator
	seekPrefix    []byte // point form: the scan prefix, prepended to seek targets
	prefixLen     int    // key bytes before the group identity
	emitOffset    int    // group bytes to strip when emitting the entity
	pin           uint64
	rangeMode     bool
	variableValue bool // range values are self-delimiting metadata encodings
	// collapseCells yields the account of a live account\x00color group
	// once, however many of its cells are live.
	collapseCells bool

	current   []byte
	started   bool
	exhausted bool
	floor     seekFloor
	err       error
}

// errInvariantEventRangeSeek fails a query that composed a range-form event
// iterator without materializing it first — see NewEventResolveRangeIterator.
var errInvariantEventRangeSeek = errors.New("invariant: EventResolveIterator range form Seek called; materialize into a SliceIterator before composing")

// NewEventResolveIterator scans metadata or exists groups as of pin.
func NewEventResolveIterator(reader dal.PebbleReader, prefix []byte, pin uint64) (*EventResolveIterator, error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: IncrementBytes(prefix),
	})
	if err != nil {
		return nil, err
	}

	return &EventResolveIterator{iter: iter, seekPrefix: prefix, prefixLen: len(prefix), pin: pin}, nil
}

// NewAccountAssetResolveIterator scans the account-by-asset cells under an
// AccountByAssetPrefix as of pin and yields each account holding at least one
// live cell, in account order.
func NewAccountAssetResolveIterator(reader dal.PebbleReader, prefix []byte, pin uint64) (*EventResolveIterator, error) {
	it, err := NewEventResolveIterator(reader, prefix, pin)
	if err != nil {
		return nil, err
	}
	it.collapseCells = true

	return it, nil
}

// NewEventResolveRangeIterator scans events across the value range
// [lower, upper) as of pin. prefixLen is the length of the shared prefix up
// to the encoded values; emitOffset is the fixed width of one encoded value
// (type tag + payload), stripped from the group to yield the entity.
func NewEventResolveRangeIterator(reader dal.PebbleReader, lower, upper []byte, prefixLen, emitOffset int, pin uint64) (*EventResolveIterator, error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return nil, err
	}

	return &EventResolveIterator{iter: iter, prefixLen: prefixLen, emitOffset: emitOffset, pin: pin, rangeMode: true}, nil
}

// NewVariableValueEventResolveRangeIterator resolves a range of self-delimiting
// encoded values. Like the fixed-width range form, callers must materialize
// and sort the emitted entities before composing or seeking the iterator.
func NewVariableValueEventResolveRangeIterator(reader dal.PebbleReader, lower, upper []byte, prefixLen int, pin uint64) (*EventResolveIterator, error) {
	it, err := NewEventResolveRangeIterator(reader, lower, upper, prefixLen, 0, pin)
	if err != nil {
		return nil, err
	}
	it.variableValue = true

	return it, nil
}

// settle resolves consecutive groups from the raw iterator's current position
// until one is live at the pin. seekTarget is the target of the seek that led
// here, or nil when advancing through Next: a scan that runs out while seeking
// proves no live group at or beyond that target, which the floor memoises.
func (it *EventResolveIterator) settleFrom(seekTarget []byte) bool {
	live := it.settle()
	if !live && seekTarget != nil && it.err == nil {
		it.floor.fail(seekTarget, it.iter.Error())
	}

	return live
}

func (it *EventResolveIterator) settle() bool {
	if it.collapseCells {
		return it.settleCells()
	}

	for it.iter.Valid() {
		row, ok := parseIndexEventRow(it.iter.Key(), it.prefixLen)
		if !ok {
			it.err = fmt.Errorf("malformed metadata event key %x", it.iter.Key())

			return false
		}

		group := append([]byte(nil), row.group...)
		live := false

		for it.iter.Valid() {
			row, ok := parseIndexEventRow(it.iter.Key(), it.prefixLen)
			if !ok {
				it.err = fmt.Errorf("malformed metadata event key %x", it.iter.Key())

				return false
			}

			if !bytes.Equal(row.group, group) {
				break
			}

			// Metadata and exists event keys are seq-ascending; the
			// latest event at or below the pin decides this group.
			if row.seq <= it.pin {
				live = row.op == IndexEventAdd
			}

			if !it.iter.Next() {
				break
			}
		}

		if live {
			offset := it.emitOffset
			if it.variableValue {
				_, n, err := DecodeValue(group)
				if err != nil {
					it.err = fmt.Errorf("decoding range event value: %w", err)

					return false
				}
				offset = n
			}
			if offset >= len(group) {
				it.err = fmt.Errorf("malformed metadata event group %x: shorter than its encoded value", group)

				return false
			}

			it.current = group[offset:]

			return true
		}
	}

	it.exhausted = true

	return false
}

// settleCells resolves account-by-asset cells from the first key of a cell.
// A cell with several events is decided by seeking to its latest event at or
// below the pin, so the cost per cell does not grow with its history. A live
// cell yields its account and skips the account's remaining cells.
func (it *EventResolveIterator) settleCells() bool {
	for it.iter.Valid() {
		first, ok := parseIndexEventRow(it.iter.Key(), it.prefixLen)
		if !ok {
			it.err = fmt.Errorf("malformed account-asset event key %x", it.iter.Key())

			return false
		}

		cell := append([]byte(nil), first.group...)
		account, ok := accountOfAssetCell(cell)
		if !ok {
			it.err = fmt.Errorf("malformed account-asset event group %x", cell)

			return false
		}

		visible := first.seq <= it.pin
		live := visible && first.op == IndexEventAdd

		_, more, err := accountAssetCellRow(it.iter, it.iter.Next(), it.prefixLen, cell)
		if err != nil {
			it.err = err

			return false
		}

		if more && visible {
			latest, found, err := accountAssetCellRow(it.iter, it.iter.SeekLT(accountAssetCellPinBound(it.seekPrefix, cell, it.pin)), it.prefixLen, cell)
			if err != nil {
				it.err = err

				return false
			}
			if !found {
				it.err = fmt.Errorf("invariant: account-asset cell %x has no event at or below pin %d after its first one", cell, it.pin)

				return false
			}
			live = latest.op == IndexEventAdd
		}

		// A single-event dead cell already left the iterator on the next cell.
		if more || live {
			skip := cell
			if live {
				skip = account
			}
			it.iter.SeekGE(accountAssetSkipKey(it.seekPrefix, skip))
			if err := it.iter.Error(); err != nil {
				it.err = err

				return false
			}
		}

		if live {
			it.current = account

			return true
		}
	}

	it.exhausted = true

	return false
}

func (it *EventResolveIterator) Next() bool {
	if it.err != nil || it.exhausted {
		return false
	}

	if !it.started {
		it.started = true
		if !it.iter.First() {
			it.exhausted = true

			return false
		}
	}

	// After a successful settle the raw iterator already rests on the next
	// group's first key.
	return it.settleFrom(nil)
}

func (it *EventResolveIterator) Current() []byte { return it.current }

func (it *EventResolveIterator) Seek(target []byte) bool {
	if it.rangeMode {
		it.err = errInvariantEventRangeSeek

		return false
	}

	if it.err != nil {
		return false
	}

	// A prior failed seek at or below target proves this one empty too.
	if it.floor.covers(target) {
		it.exhausted = true

		return false
	}

	// Absolute reposition: clear the exhausted latch so a re-seek after
	// exhaustion still finds groups (the body re-seeks from target).
	it.exhausted = false
	it.started = true

	seekKey := make([]byte, 0, len(it.seekPrefix)+len(target))
	seekKey = append(seekKey, it.seekPrefix...)
	seekKey = append(seekKey, target...)

	if !it.iter.SeekGE(seekKey) {
		it.exhausted = true
		it.floor.fail(target, it.iter.Error())

		return false
	}

	return it.settleFrom(target)
}

func (it *EventResolveIterator) Err() error {
	if it.err != nil {
		return it.err
	}

	return it.iter.Error()
}

func (it *EventResolveIterator) Close() {
	_ = it.iter.Close()
}

// Direction is the compile-time direction witness; see Iterator.Direction.
func (it *EventResolveIterator) Direction() (d Asc) { return }
