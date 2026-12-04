package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
)

// storedAuditLog retains the decoded log and, for large canonical signing
// revocations, a view of the descendant fields in the current iterator value.
// The view must be consumed before the primary iterator advances.
type storedAuditLog struct {
	log         *commonpb.Log
	cascadeWire []byte
	fragmented  *logrecord.SigningCascade
	reader      dal.PebbleReader
}

func decodeStoredAuditLogRecord(value []byte, reader dal.PebbleReader, fragmentsEnabled bool) (storedAuditLog, error) {
	record, split, err := logrecord.DecodeSigningCascade(value)
	if err != nil {
		return storedAuditLog{}, err
	}
	if split {
		if !fragmentsEnabled {
			return storedAuditLog{}, errors.New("split signing log is not supported by the published storage layout")
		}

		return storedAuditLog{log: record.Shell(), fragmented: record, reader: reader}, nil
	}

	return decodeStoredAuditLog(value)
}

func (l storedAuditLog) verifyFragmentStructure(ctx context.Context, sequence uint64) error {
	if l.fragmented == nil {
		return nil
	}

	fragments, err := l.openFragments(ctx, sequence)
	if err != nil {
		return err
	}

	return fragments.VisitRemaining(func([]byte) error { return nil })
}

func (l storedAuditLog) openFragments(ctx context.Context, sequence uint64) (*logrecord.SigningDescendantCursor, error) {
	return l.fragmented.OpenDescendantsWithScan(ctx, sequence, func(lower, upper []byte) (logrecord.SigningFragmentIterator, error) {
		return openPrimaryScan(l.reader, lower, upper)
	})
}

// Only the primary log stream can establish which sequences own fragments.
// Check fragment groups separately so removing the owning log cannot hide
// their rows. Manifest reads are capped before loading the value.
func verifySigningFragmentOwners(ctx context.Context, reader dal.PebbleReader, enabled bool) (retErr error) {
	prefix := []byte{dal.ZoneHistory, dal.SubHistoryLog}
	logs, err := openPrimaryScan(reader, prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, logs.Close()) }()

	return logrecord.ScanSigningFragmentSequences(ctx, primaryOrderedReader{reader}, func(sequence uint64) error {
		if !enabled {
			return fmt.Errorf("signing log fragments at sequence %d are not supported by the published storage layout", sequence)
		}
		var buf [10]byte
		key := binary.BigEndian.AppendUint64(append(buf[:0], prefix...), sequence)
		if !logs.SeekGE(key) || !bytes.Equal(logs.Key(), key) {
			if err := logs.Error(); err != nil {
				return err
			}

			return fmt.Errorf("orphaned signing fragments at sequence %d: log key is missing", sequence)
		}
		lazy := logs.LazyValue()
		if lazy.Len() > logrecord.MaxSigningFieldBlock {
			return fmt.Errorf("orphaned signing fragments at sequence %d: log is not a split manifest", sequence)
		}
		value, err := logs.ValueAndErr()
		if err != nil {
			return err
		}
		_, split, err := logrecord.DecodeSigningCascade(value)
		if err != nil {
			return err
		}
		if !split {
			return fmt.Errorf("orphaned signing fragments at sequence %d: log is not a split manifest", sequence)
		}

		return nil
	})
}

func decodeStoredAuditLog(value []byte) (storedAuditLog, error) {
	const minStreamSize = 2 << 10
	result := storedAuditLog{log: new(commonpb.Log)}
	if len(value) >= minStreamSize {
		if shell, wire := splitStoredSigningCascade(value); wire != nil {
			value, result.cascadeWire = shell, wire
		}
	}
	if err := result.log.UnmarshalVT(value); err != nil {
		return storedAuditLog{}, err
	}

	return result, nil
}

const (
	logPayloadField       protowire.Number = 2
	revokePayloadField    protowire.Number = 5
	revokeDescendantField protowire.Number = 2
)

// splitStoredSigningCascade recognizes a single Log.payload containing only
// the revoke variant. It validates field framing and preserves every other
// field byte for the normal decoder, including unknown fields. More complex
// encodings (for example merged oneof occurrences) keep the normal decoder.
func splitStoredSigningCascade(log []byte) (shell, revoke []byte) {
	var before, after []byte
	for remaining := log; len(remaining) != 0; {
		field, kind, n := protowire.ConsumeField(remaining)
		if n < 0 {
			return nil, nil
		}
		if field == logPayloadField {
			if revoke != nil || kind != protowire.BytesType {
				return nil, nil
			}
			_, _, tagSize := protowire.ConsumeTag(remaining)
			payload, _ := protowire.ConsumeBytes(remaining[tagSize:n])
			number, typ, size := protowire.ConsumeField(payload)
			if number != revokePayloadField || typ != protowire.BytesType || size != len(payload) {
				return nil, nil
			}
			_, _, tagSize = protowire.ConsumeTag(payload)
			revoke, _ = protowire.ConsumeBytes(payload[tagSize:])
			before, after = log[:len(log)-len(remaining)], remaining[n:]
		}
		remaining = remaining[n:]
	}
	if revoke == nil {
		return nil, nil
	}

	var reduced []byte
	found := false
	for remaining := revoke; len(remaining) != 0; {
		field, typ, n := protowire.ConsumeField(remaining)
		if n < 0 {
			return nil, nil
		}
		if field != revokeDescendantField {
			reduced = append(reduced, remaining[:n]...)
		} else {
			if typ != protowire.BytesType {
				return nil, nil
			}
			found = true
		}
		remaining = remaining[n:]
	}
	if !found {
		return nil, nil
	}

	var smallPayload [64]byte
	payload := protowire.AppendTag(smallPayload[:0], revokePayloadField, protowire.BytesType)
	payload = protowire.AppendBytes(payload, reduced)
	shell = append(shell, before...)
	shell = protowire.AppendTag(shell, logPayloadField, protowire.BytesType)
	shell = protowire.AppendBytes(shell, payload)
	shell = append(shell, after...)

	return shell, revoke
}

type storedDescendants struct {
	wire      []byte
	ids       []string
	fragments *logrecord.SigningDescendantCursor
}

type storedDescendant struct {
	wire []byte
	text string
}

func (d storedDescendant) equal(id string) bool {
	if d.wire != nil {
		return string(d.wire) == id
	}

	return d.text == id
}

func (l storedAuditLog) descendants() storedDescendants {
	return storedDescendants{wire: l.cascadeWire, ids: l.log.GetPayload().GetRevokeSigningKey().GetCascadedKeyIds()}
}

// next returns one ID without allocating an array of all descendants.
func (d *storedDescendants) next() (storedDescendant, bool, error) {
	if d.fragments != nil {
		id, err := d.fragments.Next()
		if errors.Is(err, io.EOF) {
			return storedDescendant{}, false, nil
		}
		if err != nil {
			return storedDescendant{}, false, err
		}

		return storedDescendant{wire: id}, true, nil
	}
	if len(d.ids) != 0 {
		id := d.ids[0]
		d.ids = d.ids[1:]

		return storedDescendant{text: id}, true, nil
	}
	for len(d.wire) != 0 {
		field, _, n := protowire.ConsumeField(d.wire)
		if n < 0 {
			return storedDescendant{}, false, fmt.Errorf("reading signing descendant: %w", protowire.ParseError(n))
		}
		data := d.wire[:n]
		d.wire = d.wire[n:]
		if field == revokeDescendantField {
			_, _, tagSize := protowire.ConsumeTag(data)
			value, _ := protowire.ConsumeBytes(data[tagSize:])

			return storedDescendant{wire: value}, true, nil
		}
	}

	return storedDescendant{}, false, nil
}
