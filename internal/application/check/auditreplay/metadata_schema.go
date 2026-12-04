package auditreplay

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const metadataSchemaScratchZone = 0xf2

type metadataSchemaIndex struct{ scratch dal.OrderedReader }

func metadataSchemaPrefix(ledger string, target commonpb.TargetType) []byte {
	var fieldKind byte
	switch target {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		fieldKind = 1
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		fieldKind = 2
	case commonpb.TargetType_TARGET_TYPE_LEDGER:
		fieldKind = 3
	default:
		return nil
	}
	key := binary.AppendUvarint([]byte{metadataSchemaScratchZone, fieldKind}, uint64(len(ledger)))

	return append(key, ledger...)
}

func (s metadataSchemaIndex) LedgerMetadataField(ledger string, target commonpb.TargetType, key string) (commonpb.MetadataFieldSchemaReader, error) {
	definition, err := ReadMetadataField(s.scratch, ledger, target, key)
	if err != nil || definition == nil {
		return nil, err
	}

	return definition.AsReader(), nil
}

// ReadMetadataField returns one committed declaration from audit replay.
func ReadMetadataField(reader dal.PebbleGetter, ledger string, target commonpb.TargetType, key string) (*commonpb.MetadataFieldSchema, error) {
	prefix := metadataSchemaPrefix(ledger, target)
	if prefix == nil {
		return nil, nil
	}

	return dal.ReadProto[*commonpb.MetadataFieldSchema](reader, append(prefix, key...))
}
func (s metadataSchemaIndex) StageMetadataFields(batch *dal.WriteSession, updates iter.Seq[state.AuditMetadataFieldUpdate]) error {
	for update := range updates {
		key := metadataSchemaPrefix(update.Ledger, update.Target)
		if key == nil {
			return fmt.Errorf("invalid audit replay metadata schema target %d", update.Target)
		}
		key = append(key, update.Name...)
		if update.Definition == nil {
			if err := batch.DeleteKey(key); err != nil {
				return err
			}
		} else if err := batch.SetProto(key, update.Definition); err != nil {
			return err
		}
	}

	return nil
}

// VisitMetadataFields scans the replay's committed rows for one ledger and
// metadata target without assembling a MetadataSchema map.
func VisitMetadataFields(ctx context.Context, reader dal.OrderedReader, ledger string, target commonpb.TargetType, visit func(string, *commonpb.MetadataFieldSchema)) (retErr error) {
	prefix := metadataSchemaPrefix(ledger, target)
	if prefix == nil {
		return fmt.Errorf("invalid audit replay metadata schema target %d", target)
	}
	rows, err := reader.OpenScan(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for valid := rows.First(); valid; valid = rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := string(rows.Key()[len(prefix):])
		raw, err := rows.ValueAndErr()
		if err != nil {
			return err
		}
		definition := new(commonpb.MetadataFieldSchema)
		if err := definition.UnmarshalVT(raw); err != nil {
			return fmt.Errorf("decoding replay metadata schema field %q: %w", name, err)
		}
		visit(name, definition)
	}

	return rows.Error()
}
