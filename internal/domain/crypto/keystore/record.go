package keystore

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

const versionedRowV1 byte = 1

var ErrInvalidVersionedRow = errors.New("invalid versioned signing key row")

// EncodeVersionedRow uses an unambiguous length-framed representation for a
// non-Ed25519 key. The caller stores it under SubGlobSigningKeyV2, never under
// the legacy prefix whose first 32 bytes are an unconstrained Ed25519 key.
func EncodeVersionedRow(key PublicKey, parentKeyID string) ([]byte, error) {
	if key.Algorithm <= signaturepb.Algorithm_ALGORITHM_ED25519 || len(key.Bytes) == 0 {
		return nil, ErrInvalidVersionedRow
	}
	if uint64(len(key.Bytes)) > math.MaxUint32 || uint64(len(parentKeyID)) > math.MaxUint32 ||
		len(key.Bytes) > math.MaxInt-13 || len(parentKeyID) > math.MaxInt-13-len(key.Bytes) {
		return nil, ErrInvalidVersionedRow
	}
	row := make([]byte, 1+4+4+len(key.Bytes)+4+len(parentKeyID))
	row[0] = versionedRowV1
	binary.BigEndian.PutUint32(row[1:5], uint32(key.Algorithm))
	binary.BigEndian.PutUint32(row[5:9], uint32(len(key.Bytes))) // #nosec G115 -- checked against MaxUint32 above.
	copy(row[9:], key.Bytes)
	parentOffset := 9 + len(key.Bytes)
	binary.BigEndian.PutUint32(row[parentOffset:parentOffset+4], uint32(len(parentKeyID))) // #nosec G115 -- checked against MaxUint32 above.
	copy(row[parentOffset+4:], parentKeyID)

	return row, nil
}

// DecodeVersionedRow rejects trailing bytes and truncated lengths so a corrupt
// record cannot be interpreted as another key or parent relation.
func DecodeVersionedRow(row []byte) (PublicKey, string, error) {
	if len(row) < 13 || row[0] != versionedRowV1 {
		return PublicKey{}, "", ErrInvalidVersionedRow
	}
	algorithmNumber := binary.BigEndian.Uint32(row[1:5])
	if algorithmNumber > math.MaxInt32 {
		return PublicKey{}, "", ErrInvalidVersionedRow
	}
	algorithm := signaturepb.Algorithm(algorithmNumber) // #nosec G115 -- checked against MaxInt32 above.
	keyLength := uint64(binary.BigEndian.Uint32(row[5:9]))
	if algorithm <= signaturepb.Algorithm_ALGORITHM_ED25519 || keyLength == 0 || keyLength > uint64(len(row)-13) { // #nosec G115 -- len(row) >= 13 above.
		return PublicKey{}, "", ErrInvalidVersionedRow
	}
	parentOffset := 9 + int(keyLength) // #nosec G115 -- keyLength <= len(row)-13 above, so it fits in int.
	parentLength := uint64(binary.BigEndian.Uint32(row[parentOffset : parentOffset+4]))
	if parentLength != uint64(len(row)-parentOffset-4) { // #nosec G115 -- parentOffset leaves at least four bytes in row.
		return PublicKey{}, "", ErrInvalidVersionedRow
	}

	return PublicKey{
		Algorithm: algorithm,
		Bytes:     append([]byte(nil), row[9:parentOffset]...),
	}, string(row[parentOffset+4:]), nil
}
