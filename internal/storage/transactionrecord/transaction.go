// Package transactionrecord separates primary transaction metadata from the
// transaction header without changing the logical TransactionState protobuf.
package transactionrecord

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	magic            = "\x00TXM\x01"
	headerSize       = len(magic) + 8
	canonicalKeySize = dal.LedgerNameFixedSize + 1 + 8
)

// ErrInvalidFields identifies malformed primary metadata, as opposed to a
// canceled scan or a storage error that prevents completing verification.
var ErrInvalidFields = errors.New("invalid transaction metadata fields")

type Record struct {
	State      *commonpb.TransactionState
	FieldCount uint64
	Split      bool
}

func OwnerKey(canonical []byte) []byte {
	return append([]byte{dal.ZoneAttributes, dal.SubAttrTransaction}, canonical...)
}

func FieldZone() []byte { return []byte{dal.ZonePerLedger, dal.SubPLTransactionMetadata} }

func FieldPrefix(canonical []byte) []byte {
	return append(FieldZone(), canonical...)
}

func FieldKey(canonical []byte, name string) []byte {
	return append(FieldPrefix(canonical), name...)
}

// ParseFieldKey borrows the canonical owner key from the supplied bytes.
func ParseFieldKey(key []byte) (canonical []byte, name string, err error) {
	if len(key) < 2+canonicalKeySize || !bytes.HasPrefix(key, FieldZone()) {
		return nil, "", errors.New("invalid transaction metadata key")
	}
	canonical = key[2 : 2+canonicalKeySize]
	if err := ValidateCanonicalKey(canonical); err != nil {
		return nil, "", err
	}

	return canonical, string(key[2+canonicalKeySize:]), nil
}

func ValidateCanonicalKey(canonical []byte) error {
	var tx domain.TransactionKey
	if len(canonical) != canonicalKeySize || tx.Unmarshal(canonical) != nil || tx.LedgerName == "" ||
		!bytes.Equal(canonical, tx.Bytes()) {
		return errors.New("invalid canonical transaction key")
	}

	return nil
}

// Header returns a copy without the metadata map. Its other fields borrow
// immutable protobuf data from the logical transaction.
func Header(state *commonpb.TransactionState) *commonpb.TransactionState {
	header := &commonpb.TransactionState{
		CreatedByLog: state.GetCreatedByLog(), Timestamp: state.GetTimestamp(),
		Postings: state.GetPostings(), RevertedByTransaction: state.GetRevertedByTransaction(),
		RevertedAt: state.GetRevertedAt(), RevertsTransaction: state.GetRevertsTransaction(),
	}
	header.ProtoReflect().SetUnknown(state.ProtoReflect().GetUnknown())

	return header
}

func Encode(state *commonpb.TransactionState) ([]byte, error) {
	body, err := Header(state).MarshalVT()
	if err != nil {
		return nil, err
	}
	raw := make([]byte, 0, headerSize+len(body))
	raw = append(raw, magic...)
	raw = binary.BigEndian.AppendUint64(raw, uint64(len(state.GetMetadata())))

	return append(raw, body...), nil
}

func Decode(raw []byte) (Record, error) {
	r := Record{State: new(commonpb.TransactionState)}
	if len(raw) != 0 && raw[0] == 0 {
		if len(raw) < headerSize || !bytes.HasPrefix(raw, []byte(magic)) {
			return Record{}, errors.New("invalid transaction metadata manifest")
		}
		r.FieldCount, r.Split = binary.BigEndian.Uint64(raw[len(magic):headerSize]), true
		raw = raw[headerSize:]
	}
	if err := r.State.UnmarshalVT(raw); err != nil {
		return Record{}, err
	}
	if r.Split && len(r.State.GetMetadata()) != 0 {
		return Record{}, errors.New("transaction metadata present in split header")
	}

	return r, nil
}

// DecodeSplit rejects an unsplit row before materializing any legacy map.
func DecodeSplit(raw []byte) (Record, error) {
	if !bytes.HasPrefix(raw, []byte(magic)) {
		return Record{}, errors.New("unsplit transaction under the fragmented storage schema")
	}

	return Decode(raw)
}

func ReadHeader(reader dal.PebbleGetter, canonical []byte) (Record, error) {
	raw, err := dal.GetValue(reader, OwnerKey(canonical))
	if err != nil || raw == nil {
		return Record{}, err
	}

	return Decode(raw)
}

func (r Record) Materialize(ctx context.Context, reader dal.PebbleReader, canonical []byte) (*commonpb.TransactionState, error) {
	if !r.Split {
		return r.State, nil
	}
	if err := r.VisitFields(ctx, dal.OrderedPebble(reader), canonical, func(name string, value *commonpb.MetadataValue) error {
		if r.State.Metadata == nil {
			r.State.Metadata = make(map[string]*commonpb.MetadataValue)
		}
		r.State.Metadata[name] = value

		return nil
	}); err != nil {
		return nil, err
	}

	return r.State, nil
}

func (r Record) VisitFields(ctx context.Context, reader dal.OrderedReader, canonical []byte, visit func(string, *commonpb.MetadataValue) error) (retErr error) {
	prefix := FieldPrefix(canonical)
	rows, err := reader.OpenScan(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	_, err = r.VisitFieldRows(ctx, rows, rows.First(), prefix, visit)

	return err
}

// VisitFieldRows consumes one owner's fields from an already positioned
// iterator. It returns whether the cursor is still positioned on a row.
// The caller seeks to prefix or to the first later key and owns the cursor.
func (r Record) VisitFieldRows(ctx context.Context, rows dal.OrderedIterator, valid bool, prefix []byte, visit func(string, *commonpb.MetadataValue) error) (bool, error) {
	var seen uint64
	for ; valid && bytes.HasPrefix(rows.Key(), prefix); valid = rows.Next() {
		if err := ctx.Err(); err != nil {
			return valid, err
		}
		if seen == r.FieldCount {
			return valid, fmt.Errorf("%w: transaction metadata has more than %d fields", ErrInvalidFields, r.FieldCount)
		}
		raw, err := rows.ValueAndErr()
		if err != nil {
			return valid, err
		}
		var value commonpb.MetadataValue
		if err := value.UnmarshalVT(raw); err != nil {
			return valid, fmt.Errorf("%w: decoding transaction metadata value: %w", ErrInvalidFields, err)
		}
		if err := visit(string(rows.Key()[len(prefix):]), &value); err != nil {
			return valid, err
		}
		seen++
	}
	if err := rows.Error(); err != nil {
		return valid, err
	}
	if seen != r.FieldCount {
		return valid, fmt.Errorf("%w: transaction metadata expected %d fields, found %d", ErrInvalidFields, r.FieldCount, seen)
	}

	return valid, nil
}

func ReadField(reader dal.PebbleGetter, canonical []byte, name string) (*commonpb.MetadataValue, error) {
	r, err := ReadHeader(reader, canonical)
	if err != nil || r.State == nil {
		return nil, err
	}
	if !r.Split {
		return r.State.GetMetadata()[name], nil
	}

	return dal.ReadProto[*commonpb.MetadataValue](reader, FieldKey(canonical, name))
}

// StageFields stages a delta when previous is known. When replacing an owner
// whose former fields are unknown, reset covers all its physical rows.
func StageFields(batch *dal.WriteSession, canonical []byte, previous, current map[string]*commonpb.MetadataValue, reset bool) error {
	if reset {
		if err := DeleteFields(batch, canonical); err != nil {
			return err
		}
		previous = nil
	}
	for name := range previous {
		if _, exists := current[name]; !exists {
			if err := batch.DeleteKey(FieldKey(canonical, name)); err != nil {
				return err
			}
		}
	}
	for name, value := range current {
		if before, exists := previous[name]; exists && proto.Equal(before, value) {
			continue
		}
		key := FieldKey(canonical, name)
		if value == nil {
			if err := batch.SetBytes(key, nil); err != nil {
				return err
			}

			continue
		}
		if err := batch.SetProto(key, value); err != nil {
			return err
		}
	}

	return nil
}

func DeleteFields(batch *dal.WriteSession, canonical []byte) error {
	prefix := FieldPrefix(canonical)

	return batch.DeleteRangeNoSync(prefix, dal.PrefixUpperBound(prefix))
}
