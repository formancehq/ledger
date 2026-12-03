package readstore

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble/v2"
)

// indexEventRow is one decoded row in an event-backed read index. group aliases
// the key and must be copied before advancing a Pebble iterator.
type indexEventRow struct {
	group []byte
	seq   uint64
	op    byte
}

// parseIndexEventRow is the shared row decoder for forward and reverse pin
// resolution and event GC. Every event zone uses the common suffix.
func parseIndexEventRow(key []byte, prefixLen int) (indexEventRow, bool) {
	group, seq, op, ok := parseEventKey(key, prefixLen)
	if !ok {
		return indexEventRow{}, false
	}

	return indexEventRow{group: group, seq: seq, op: op}, true
}

// parseEventKey splits an event key into (group, seq, op) independently of
// scan direction. The fixed suffix locates the terminator from the right.
// Unknown operations and malformed keys must fail the caller's scan loudly.
func parseEventKey(key []byte, prefixLen int) (group []byte, seq uint64, op byte, ok bool) {
	if len(key) < prefixLen {
		return nil, 0, 0, false
	}
	rest := key[prefixLen:]
	tpos := len(rest) - indexEventSuffixLen - 1
	if tpos < 0 || rest[tpos] != indexEventTerminator {
		return nil, 0, 0, false
	}

	if op := rest[tpos+9]; !validEventOp(op) {
		return nil, 0, 0, false
	}

	return rest[:tpos], binary.BigEndian.Uint64(rest[tpos+1 : tpos+9]), rest[tpos+9], true
}

// accountAssetCellRow decodes the row the raw iterator rests on after a move
// that returned valid, and reports whether it belongs to cell.
func accountAssetCellRow(iter *pebble.Iterator, valid bool, prefixLen int, cell []byte) (indexEventRow, bool, error) {
	if !valid {
		return indexEventRow{}, false, iter.Error()
	}

	row, ok := parseIndexEventRow(iter.Key(), prefixLen)
	if !ok {
		return indexEventRow{}, false, fmt.Errorf("malformed account-asset event key %x", iter.Key())
	}

	return row, bytes.Equal(row.group, cell), nil
}
