package query

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
)

// LogDecoder binds logical log decoding to one reader. It checks the
// published layout on the first split record; legacy-only reads need no
// additional lookup. Do not share a decoder between readers or goroutines.
type LogDecoder struct {
	reader       dal.PebbleReader
	schemaKnown  bool
	splitEnabled bool
}

func NewLogDecoder(reader dal.PebbleReader) *LogDecoder {
	return &LogDecoder{reader: reader}
}

// FragmentedStorageEnabled validates the persisted format barrier before
// interpreting split manifests. A resumed migration must finish before
// any serving reader can interpret its unpublished data.
func FragmentedStorageEnabled(reader dal.PebbleGetter) (bool, error) {
	layout, err := dal.ReadStorageLayout(reader)

	return layout == dal.FragmentedStorageLayout, err
}

// SigningCascade returns the split log shell when value uses the fragmented
// format. A nil record with no error is an ordinary protobuf log.
func (d *LogDecoder) SigningCascade(value []byte) (*logrecord.SigningCascade, error) {
	record, split, err := logrecord.DecodeSigningCascade(value)
	if err != nil || !split {
		return nil, err
	}
	if !d.schemaKnown {
		enabled, err := FragmentedStorageEnabled(d.reader)
		if err != nil {
			return nil, err
		}
		d.schemaKnown = true
		d.splitEnabled = enabled
	}
	if !d.splitEnabled {
		return nil, errors.New("split signing log is not supported by the published storage layout")
	}

	return record, nil
}

// Decode restores one persisted log. The sequence in the key selects the
// fragments; the logical sequence remains exactly as stored in the payload.
func (d *LogDecoder) Decode(ctx context.Context, key, value []byte, into *commonpb.Log) error {
	return d.decode(ctx, key, value, into, true)
}

func (d *LogDecoder) decode(ctx context.Context, key, value []byte, into *commonpb.Log, materialize bool) error {
	record, err := d.SigningCascade(value)
	if err != nil {
		return err
	}
	if record == nil {
		return into.UnmarshalVT(value)
	}
	if len(key) != 10 || key[0] != dal.ZoneHistory || key[1] != dal.SubHistoryLog {
		return fmt.Errorf("invalid split signing log key: %x", key)
	}

	sequence := binary.BigEndian.Uint64(key[2:])
	if materialize {
		return record.MaterializeInto(ctx, d.reader, sequence, into)
	}
	if err := record.VisitDescendants(ctx, d.reader, sequence, func([]byte) error { return nil }); err != nil {
		return err
	}
	into.Sequence = record.Shell().GetSequence()

	return nil
}
