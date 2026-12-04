package logrecord

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ScanSigningFragmentSequences visits each physical signing fragment group
// in sequence order, without reading its values. A checker must join this
// stream to the split manifests to catch fragments with no matching log.
func ScanSigningFragmentSequences(ctx context.Context, reader dal.OrderedReader, visit func(uint64) error) (retErr error) {
	prefix := []byte{dal.ZoneHistory, dal.SubHistoryLogFragment}
	rows, err := reader.OpenScan(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()

	var last uint64
	for valid := rows.First(); valid; valid = rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := rows.Key()
		if len(key) != len(prefix)+16 {
			return fmt.Errorf("malformed history log fragment key of %d bytes", len(key))
		}
		sequence := binary.BigEndian.Uint64(key[len(prefix):])
		if sequence == 0 {
			return errors.New("history log fragment key has zero sequence")
		}
		if sequence != last {
			if err := visit(sequence); err != nil {
				return err
			}
			last = sequence
		}
	}

	return rows.Error()
}
