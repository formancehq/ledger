package check

import (
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// storedAuditLog retains the decoded log and, for large canonical signing
// revocations, a view of the descendant fields in the current iterator value.
// The view must be consumed before the primary iterator advances.
type storedAuditLog struct {
	log         *commonpb.Log
	cascadeWire []byte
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
	wire []byte
	ids  []string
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
