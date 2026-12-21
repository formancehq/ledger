package readstore

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// NamespaceBalance separates balance events from user metadata.
const NamespaceBalance = "b:"

// BalanceIndexField identifies one exact asset and color without aliases.
func BalanceIndexField(assetBase string, precision uint8, color string) string {
	return assetBase + "/" + strconv.FormatUint(uint64(precision), 10) + ":" + color
}

// BalanceIndexPrefixV bounds the numeric index for one asset and color.
func BalanceIndexPrefixV(kb *dal.KeyBuilder, ledger, assetBase string, precision uint8, color string, version uint32) []byte {
	return MetadataIndexPrefixV(kb, ledger, NamespaceBalance, BalanceIndexField(assetBase, precision, color), version)
}

// BalanceReverseMapKeyV is builder bookkeeping, never a query-facing value.
func BalanceReverseMapKeyV(kb *dal.KeyBuilder, ledger, account, field string, version uint32) []byte {
	return kb.Reset().PutByte(PrefixReverseMap).PutLedgerNameFixed(ledger).PutNamespace(NamespaceBalance).PutStringNull(field).PutUint32(version).PutBytes([]byte(account)).Consume()
}

// EncodeBalance encodes arbitrary signed integers in numeric byte order using
// a metadata string envelope. Fixed-width magnitude lengths order positives;
// complementing negative lengths and magnitudes reverses their order.
func EncodeBalance(dst []byte, value *big.Int) []byte {
	magnitude := value.Bytes()
	body := fmt.Sprintf("%016x", len(magnitude)) + hex.EncodeToString(magnitude)
	sign := "1"
	if value.Sign() < 0 {
		sign = "0"
		data := []byte(body)
		for i, c := range data {
			data[i] = "fedcba9876543210"[strings.IndexByte("0123456789abcdef", c)]
		}
		body = string(data)
	}

	return EncodeString(dst, sign+body)
}

// DecodeBalance validates and decodes a complete EncodeBalance value.
func DecodeBalance(encoded []byte) (*big.Int, error) {
	if len(encoded) < 19 || encoded[0] != TypeTagString || encoded[len(encoded)-1] != 0 {
		return nil, errors.New("invalid balance encoding")
	}
	body := append([]byte(nil), encoded[2:len(encoded)-1]...)
	negative := encoded[1] == '0'
	if !negative && encoded[1] != '1' {
		return nil, errors.New("invalid balance sign")
	}
	for i, c := range body {
		n := strings.IndexByte("0123456789abcdef", c)
		if n < 0 {
			return nil, errors.New("invalid balance digit")
		}
		if negative {
			body[i] = "fedcba9876543210"[n]
		}
	}
	size, err := strconv.ParseUint(string(body[:16]), 16, 64)
	if err != nil || size != uint64(len(body[16:]))/2 || (len(body)-16)%2 != 0 {
		return nil, errors.New("invalid balance magnitude length")
	}
	magnitude, err := hex.DecodeString(string(body[16:]))
	if err != nil {
		return nil, err
	}
	if len(magnitude) > 0 && magnitude[0] == 0 {
		return nil, errors.New("noncanonical balance magnitude")
	}
	value := new(big.Int).SetBytes(magnitude)
	if negative {
		if value.Sign() == 0 {
			return nil, errors.New("negative zero balance")
		}
		value.Neg(value)
	}

	return value, nil
}
