package dal

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// HistoryReferenceTag is an invalid protobuf tag. Live history indexes use
// it to distinguish audit references from inline rows in disposable replay
// stores. It is also the entire value at an applied-proposal reference key,
// whose sequence already identifies the audit record.
const HistoryReferenceTag byte = 0

// EncodeLogReference identifies the audit entry that owns a log's payload.
// The log key identifies the exact position inside the record's log range.
func EncodeLogReference(sequence uint64) [9]byte {
	var value [9]byte
	binary.BigEndian.PutUint64(value[1:], sequence)

	return value
}

// DecodeLogReference returns zero for an inline protobuf value.
func DecodeLogReference(value []byte) (uint64, error) {
	if len(value) == 0 || value[0] != HistoryReferenceTag {
		return 0, nil
	}
	if len(value) != 9 {
		return 0, fmt.Errorf("invalid log reference length %d", len(value))
	}
	sequence := binary.BigEndian.Uint64(value[1:])
	if sequence == 0 {
		return 0, errors.New("invalid zero audit sequence in log reference")
	}

	return sequence, nil
}
