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
//     encoded value, nullFlag, or asset/precision, so a group IS an entity and Current()
//     yields it directly. The absolute Seek contract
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
	iter       *pebble.Iterator
	seekPrefix []byte // point form: the scan prefix, prepended to seek targets
	prefixLen  int    // key bytes before the group identity
	emitOffset int    // group bytes to strip when emitting the entity
	pin        uint64
	rangeMode  bool
	assetMode  bool

	current   []byte
	started   bool
	exhausted bool
	floor     seekFloor
	err       error
}

// errInvariantEventRangeSeek fails a query that composed a range-form event
// iterator without materializing it first — see NewEventResolveRangeIterator.
var errInvariantEventRangeSeek = errors.New("invariant: EventResolveIterator range form Seek called; materialize into a SliceIterator before composing")

// NewEventResolveIterator scans metadata, exists, or account-by-asset groups
// as of pin. Account-by-asset also accepts RC.5 first-touch rows whose value
// holds the sequence; frozen query checkpoints may retain those rows.
func NewEventResolveIterator(reader dal.PebbleReader, prefix []byte, pin uint64) (*EventResolveIterator, error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: IncrementBytes(prefix),
	})
	if err != nil {
		return nil, err
	}

	return &EventResolveIterator{iter: iter, seekPrefix: prefix, prefixLen: len(prefix), pin: pin, assetMode: len(prefix) > 0 && prefix[0] == PrefixAccountByAsset}, nil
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
	if it.assetMode {
		return it.settleAsset()
	}

	for it.iter.Valid() {
		row, ok := parseIndexEventRow(it.iter, it.prefixLen)
		if !ok {
			it.err = fmt.Errorf("malformed metadata event key %x", it.iter.Key())

			return false
		}

		group := append([]byte(nil), row.group...)
		live := false

		for it.iter.Valid() {
			row, ok := parseIndexEventRow(it.iter, it.prefixLen)
			if !ok {
				it.err = fmt.Errorf("malformed metadata event key %x", it.iter.Key())

				return false
			}

			if !bytes.Equal(row.group, group) {
				break
			}

			// Event keys are seq-ascending. An RC.5 plain row sorts first
			// regardless of its stamp, but 0x0C only has ADD events, so any
			// visible row makes that account a member at the pin.
			if row.seq <= it.pin {
				live = row.op == IndexEventAdd
			}

			if !it.iter.Next() {
				break
			}
		}

		if live {
			if it.emitOffset > len(group) {
				it.err = fmt.Errorf("malformed metadata event group %x: shorter than its encoded value", group)

				return false
			}

			it.current = group[it.emitOffset:]

			return true
		}
	}

	it.exhausted = true

	return false
}

// Account/asset history is ADD-only. The first event at or below the pin
// proves membership; a legacy row can precede an earlier backfill event, so
// only an invisible legacy row needs one more inspection. Jumping beyond the
// account terminator avoids walking every later touch in a hot group.
func (it *EventResolveIterator) settleAsset() bool {
	for it.iter.Valid() {
		row, ok := parseIndexEventRow(it.iter, it.prefixLen)
		if !ok {
			it.err = fmt.Errorf("malformed account/asset event key %x", it.iter.Key())

			return false
		}
		group := append([]byte(nil), row.group...)
		live := row.seq <= it.pin
		if !live && row.legacy {
			advanced := it.iter.Next()
			if err := it.iter.Error(); err != nil {
				it.err = err

				return false
			}
			if advanced {
				row, ok = parseIndexEventRow(it.iter, it.prefixLen)
				if !ok {
					it.err = fmt.Errorf("malformed account/asset event key %x", it.iter.Key())

					return false
				}
				live = bytes.Equal(row.group, group) && row.seq <= it.pin
			}
		}

		// The terminator is 0x00; 0x01 is after every event in this
		// group but before any account whose address extends this one.
		next := make([]byte, 0, it.prefixLen+len(group)+1)
		next = append(next, it.seekPrefix...)
		next = append(next, group...)
		next = append(next, indexEventTerminator+1)
		it.iter.SeekGE(next)
		if err := it.iter.Error(); err != nil {
			it.err = err

			return false
		}
		if live {
			it.current = group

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
