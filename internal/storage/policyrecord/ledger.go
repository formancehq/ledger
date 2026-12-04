// Package policyrecord encodes independent physical copies of a ledger policy
// without changing the logical LedgerInfo protobuf.
package policyrecord

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type Projection byte

const (
	Canonical Projection = 1
	Global    Projection = 2
)

type FieldKind byte

const (
	AccountType FieldKind = iota
	AccountField
	TransactionField
	LedgerField
	LedgerMetadata
	fieldKinds
)

const (
	magic      = "\x00LGP"
	version    = 1
	headerSize = len(magic) + 1 + 8*int(fieldKinds)
)

// Record contains a logical LedgerInfo shell with its variable maps out of
// line. The key of the owning projection identifies its field namespace.
type Record struct {
	shell  *commonpb.LedgerInfo
	counts [fieldKinds]uint64
}

func policyPrefix(projection Projection) []byte {
	return []byte{dal.ZonePerLedger, dal.SubPLLedgerPolicy, byte(projection)}
}

func ledgerPrefix(projection Projection, ledger string) ([]byte, error) {
	if projection != Canonical && projection != Global {
		return nil, fmt.Errorf("invalid ledger policy projection %d", projection)
	}
	if ledger == "" || strings.ContainsRune(ledger, 0) {
		return nil, errors.New("invalid ledger policy owner key")
	}
	prefix := binary.AppendUvarint(policyPrefix(projection), uint64(len(ledger)))

	return append(prefix, ledger...), nil
}

// OwnerKey locates the original LedgerInfo key for the physical projection.
func OwnerKey(projection Projection, ledger string) ([]byte, error) {
	if ledger == "" || strings.ContainsRune(ledger, 0) {
		return nil, errors.New("invalid ledger policy owner key")
	}
	switch projection {
	case Canonical:
		return append([]byte{dal.ZoneAttributes, dal.SubAttrLedger}, ledger...), nil
	case Global:
		return dal.NewKeyBuilder().PutZonePrefix(dal.ZoneGlobal, dal.SubGlobLedgerInfo).PutLedgerName(ledger).Build(), nil
	default:
		return nil, fmt.Errorf("invalid ledger policy projection %d", projection)
	}
}

// OwnerName decodes the identity from a physical owner key.
func OwnerName(projection Projection, key []byte) (string, error) {
	if len(key) < 3 {
		return "", errors.New("truncated ledger policy owner key")
	}
	suffix := key[2:]
	if projection == Global {
		suffix = bytes.TrimSuffix(suffix, []byte{0})
	}
	name := string(suffix)
	owner, err := OwnerKey(projection, name)
	if err != nil || !bytes.Equal(owner, key) {
		return "", errors.New("invalid ledger policy owner key")
	}

	return name, nil
}

// Stage replaces one physical projection's entire field keyspace and
// returns its manifest. The caller must put the manifest and commit both
// with the same write session. An error requires canceling that session.
func Stage(batch *dal.WriteSession, projection Projection, ledger string, info *commonpb.LedgerInfo) ([]byte, error) {
	manifest, err := EncodeManifest(info)
	if err != nil {
		return nil, err
	}
	if err := StageFields(batch, projection, ledger, info); err != nil {
		return nil, err
	}

	return manifest, nil
}

// EncodeManifest encodes only the owner row. The same write session must
// replace the field rows using StageFields with the same LedgerInfo.
func EncodeManifest(info *commonpb.LedgerInfo) ([]byte, error) {
	if info == nil {
		return nil, errors.New("cannot split a nil LedgerInfo")
	}
	shell, err := ledgerPolicyShell(info).MarshalVT()
	if err != nil {
		return nil, fmt.Errorf("encoding ledger policy shell: %w", err)
	}
	schema := info.GetMetadataSchema()
	manifest := append([]byte(magic), version)
	for _, count := range [...]uint64{
		uint64(len(info.GetAccountTypes())),
		uint64(len(schema.GetAccountFields())),
		uint64(len(schema.GetTransactionFields())),
		uint64(len(schema.GetLedgerFields())),
		uint64(len(info.GetMetadata())),
	} {
		manifest = binary.BigEndian.AppendUint64(manifest, count)
	}

	return append(manifest, shell...), nil
}

// DeleteFields removes all fields owned by a projection row.
func DeleteFields(batch *dal.WriteSession, projection Projection, ledger string) error {
	prefix, err := ledgerPrefix(projection, ledger)
	if err != nil {
		return err
	}

	return batch.DeleteRangeNoSync(prefix, dal.PrefixUpperBound(prefix))
}

// StageFields replaces the field rows in the owner's write session.
func StageFields(batch *dal.WriteSession, projection Projection, ledger string, info *commonpb.LedgerInfo) error {
	prefix, err := ledgerPrefix(projection, ledger)
	if err != nil {
		return err
	}
	if err := batch.DeleteRangeNoSync(prefix, dal.PrefixUpperBound(prefix)); err != nil {
		return err
	}

	return writeFields(batch, prefix, info)
}

// StageNewFields writes fields for an owner proved absent before the batch.
// Avoid a range tombstone for a keyspace that has never been populated.
func StageNewFields(batch *dal.WriteSession, projection Projection, ledger string, info *commonpb.LedgerInfo) error {
	prefix, err := ledgerPrefix(projection, ledger)
	if err != nil {
		return err
	}

	return writeFields(batch, prefix, info)
}

func writeFields(batch *dal.WriteSession, prefix []byte, info *commonpb.LedgerInfo) error {
	schema := info.GetMetadataSchema()
	if err := stageFields(batch, prefix, AccountType, info.GetAccountTypes()); err != nil {
		return err
	}
	if err := stageFields(batch, prefix, AccountField, schema.GetAccountFields()); err != nil {
		return err
	}
	if err := stageFields(batch, prefix, TransactionField, schema.GetTransactionFields()); err != nil {
		return err
	}
	if err := stageFields(batch, prefix, LedgerField, schema.GetLedgerFields()); err != nil {
		return err
	}
	if err := stageFields(batch, prefix, LedgerMetadata, info.GetMetadata()); err != nil {
		return err
	}

	return nil
}

type fieldValue interface {
	proto.Message
	MarshalDeterministicVT([]byte) []byte
	UnmarshalVT([]byte) error
}

func stageFields[T fieldValue](batch *dal.WriteSession, prefix []byte, kind FieldKind, fields map[string]T) error {
	keyPrefix := append(bytes.Clone(prefix), byte(kind))
	var value []byte
	for name, field := range fields {
		key := append(bytes.Clone(keyPrefix), name...)
		value = value[:0]
		if !field.ProtoReflect().IsValid() {
			value = append(value, 0)
		} else {
			value = field.MarshalDeterministicVT(append(value, 1))
		}
		if err := batch.SetBytes(key, value); err != nil {
			return err
		}
	}

	return nil
}

func ledgerPolicyShell(info *commonpb.LedgerInfo) *commonpb.LedgerInfo {
	shell := &commonpb.LedgerInfo{
		Name:                   info.GetName(),
		Id:                     info.GetId(),
		CreatedAt:              info.GetCreatedAt(),
		DeletedAt:              info.GetDeletedAt(),
		Mode:                   info.GetMode(),
		MirrorSource:           info.GetMirrorSource(),
		MirrorSyncProgress:     info.GetMirrorSyncProgress(),
		DefaultEnforcementMode: info.GetDefaultEnforcementMode(),
	}
	shell.ProtoReflect().SetUnknown(info.ProtoReflect().GetUnknown())
	if schema := info.GetMetadataSchema(); schema != nil {
		shell.MetadataSchema = &commonpb.MetadataSchema{}
		shell.GetMetadataSchema().ProtoReflect().SetUnknown(schema.ProtoReflect().GetUnknown())
	}

	return shell
}

// Decode recognizes a split manifest. Its leading zero tag cannot alias a
// valid legacy LedgerInfo. The caller must enforce the persisted schema.
func Decode(raw []byte) (record *Record, split bool, err error) {
	if !bytes.HasPrefix(raw, []byte(magic)) {
		return nil, false, nil
	}
	if len(raw) < headerSize {
		return nil, true, errors.New("truncated ledger policy manifest")
	}
	if raw[len(magic)] != version {
		return nil, true, fmt.Errorf("unsupported ledger policy manifest version %d", raw[len(magic)])
	}
	record = &Record{shell: new(commonpb.LedgerInfo)}
	header := raw[len(magic)+1 : headerSize]
	for i := range record.counts {
		record.counts[i] = binary.BigEndian.Uint64(header[i*8:])
	}
	if err := record.shell.UnmarshalVT(raw[headerSize:]); err != nil {
		return nil, true, fmt.Errorf("decoding ledger policy shell: %w", err)
	}
	schema := record.shell.GetMetadataSchema()
	if len(record.shell.GetAccountTypes()) != 0 || len(record.shell.GetMetadata()) != 0 ||
		len(schema.GetAccountFields()) != 0 || len(schema.GetTransactionFields()) != 0 || len(schema.GetLedgerFields()) != 0 {
		return nil, true, errors.New("ledger policy manifest contains inline fields")
	}
	if schema == nil && (record.counts[AccountField] != 0 || record.counts[TransactionField] != 0 || record.counts[LedgerField] != 0) {
		return nil, true, errors.New("ledger policy fields require a schema message")
	}

	return record, true, nil
}

// Shell returns the read-only owner message without its field maps.
func (r *Record) Shell() *commonpb.LedgerInfo {
	return r.shell
}

type Field struct {
	Kind    FieldKind
	Name    string
	Value   []byte
	Present bool // false encodes a nil protobuf map value
}

// VisitFields visits physically ordered rows, holding only the current value.
// The field value is borrowed until visit returns. Use a reader pinned to
// the same snapshot as the manifest. Each row originates in one input field.
func (r *Record) VisitFields(ctx context.Context, reader dal.OrderedReader, projection Projection, ledger string, visit func(Field) error) (retErr error) {
	prefix, err := ledgerPrefix(projection, ledger)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	rows, err := reader.OpenScan(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	var counts [fieldKinds]uint64
	for valid := rows.First(); valid; valid = rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := rows.Key()
		if len(key) <= len(prefix) {
			return errors.New("ledger policy field has no kind")
		}
		kind := FieldKind(key[len(prefix)])
		index := int(kind)
		if index >= len(counts) {
			return fmt.Errorf("invalid ledger policy field kind %d", kind)
		}
		if counts[index] == r.counts[index] { // #nosec G602 -- index is a byte checked against the length of both arrays.
			return fmt.Errorf("surplus ledger policy fields of kind %d", kind)
		}
		value, err := rows.ValueAndErr()
		if err != nil {
			return err
		}
		if len(value) == 0 || value[0] > 1 || (value[0] == 0 && len(value) != 1) {
			return errors.New("invalid ledger policy field encoding")
		}
		field := Field{Kind: kind, Name: string(key[len(prefix)+1:]), Present: value[0] == 1, Value: value[1:]}
		if err := visit(field); err != nil {
			return err
		}
		counts[index]++ // #nosec G602 -- index is a byte checked against the array length above.
	}
	if err := rows.Error(); err != nil {
		return err
	}
	if counts != r.counts {
		return fmt.Errorf("incomplete ledger policy fields: have %v, want %v", counts, r.counts)
	}

	return nil
}

// Materialize reconstructs the legacy LedgerInfo for clients and state
// hydration. The checker uses VisitFields instead.
func (r *Record) Materialize(ctx context.Context, reader dal.PebbleReader, projection Projection, ledger string) (*commonpb.LedgerInfo, error) {
	info := r.shell.CloneVT()
	schema := info.GetMetadataSchema()
	if err := r.VisitFields(ctx, dal.OrderedPebble(reader), projection, ledger, func(field Field) error {
		var err error
		switch field.Kind {
		case AccountType:
			info.AccountTypes, err = appendField(info.GetAccountTypes(), field, func() *commonpb.AccountType { return new(commonpb.AccountType) })
		case AccountField:
			schema.AccountFields, err = appendField(schema.GetAccountFields(), field, newMetadataField)
		case TransactionField:
			schema.TransactionFields, err = appendField(schema.GetTransactionFields(), field, newMetadataField)
		case LedgerField:
			schema.LedgerFields, err = appendField(schema.GetLedgerFields(), field, newMetadataField)
		case LedgerMetadata:
			info.Metadata, err = appendField(info.GetMetadata(), field, func() *commonpb.MetadataValue { return new(commonpb.MetadataValue) })
		}

		return err
	}); err != nil {
		return nil, err
	}

	return info, nil
}

func newMetadataField() *commonpb.MetadataFieldSchema { return new(commonpb.MetadataFieldSchema) }

func appendField[T fieldValue](fields map[string]T, field Field, newValue func() T) (map[string]T, error) {
	var value T
	if field.Present {
		value = newValue()
		if err := value.UnmarshalVT(field.Value); err != nil {
			return nil, fmt.Errorf("decoding ledger policy field %q: %w", field.Name, err)
		}
	}
	if fields == nil {
		fields = make(map[string]T)
	}
	fields[field.Name] = value

	return fields, nil
}
