package policyrecord

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ScanFieldOwners visits each physical field group, including those for
// which no manifest exists. It reads no field values.
func ScanFieldOwners(ctx context.Context, reader dal.OrderedReader, visit func(Projection, string) error) (retErr error) {
	prefix := []byte{dal.ZonePerLedger, dal.SubPLLedgerPolicy}
	rows, err := reader.OpenScan(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	var priorProjection Projection
	var priorLedger string
	for valid := rows.First(); valid; valid = rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		projection, ledger, err := decodeFieldOwner(rows.Key())
		if err != nil {
			return err
		}
		if projection != priorProjection || ledger != priorLedger {
			if err := visit(projection, ledger); err != nil {
				return err
			}
			priorProjection, priorLedger = projection, ledger
		}
	}

	return rows.Error()
}

func decodeFieldOwner(key []byte) (Projection, string, error) {
	if len(key) < 5 {
		return 0, "", errors.New("truncated ledger policy field key")
	}
	projection := Projection(key[2])
	length, n := binary.Uvarint(key[3:])
	if n <= 0 || length == 0 || length > math.MaxInt {
		return 0, "", errors.New("invalid ledger policy field owner length")
	}
	size := int(length)
	if size >= len(key[3+n:]) {
		return 0, "", errors.New("truncated ledger policy field owner")
	}
	ownerEnd := 3 + n + size
	ledger := string(key[3+n : ownerEnd])
	owner, err := ledgerPrefix(projection, ledger)
	if err != nil {
		return 0, "", err
	}
	if !bytes.Equal(owner, key[:ownerEnd]) {
		return 0, "", errors.New("noncanonical ledger policy owner key")
	}
	if kind := FieldKind(key[ownerEnd]); kind >= fieldKinds {
		return 0, "", fmt.Errorf("invalid ledger policy field kind %d", kind)
	}

	return projection, ledger, nil
}
