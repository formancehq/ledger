package auditpb

import (
	"crypto/sha256"
	"fmt"
	"hash"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// Digest authenticates the deterministic AuditEffects preimage through the
// audit chain. The preimage itself is never persisted.
func (m *AuditEffects) Digest() []byte {
	digest := sha256.Sum256(m.MarshalDeterministicVT(nil))

	return digest[:]
}

// AppendLogToDigest writes field 1 of the AuditEffects preimage. Its value
// uses the same deterministic encoding as the primary log row.
func AppendLogToDigest(digest hash.Hash, value []byte) {
	var prefix [1 + protowireMaxLengthBytes]byte
	framing := protowire.AppendTag(prefix[:0], 1, protowire.BytesType)
	framing = protowire.AppendVarint(framing, uint64(len(value)))
	_, _ = digest.Write(framing) // hash.Hash.Write never returns an error.
	_, _ = digest.Write(value)
}

const protowireMaxLengthBytes = 10

// AppendTransientEffectsToDigest writes the trailing map of the AuditEffects
// preimage. Its field number belongs to the preimage, independently of storage.
func AppendTransientEffectsToDigest(digest hash.Hash, effects *AuditTransientEffects) {
	if len(effects.GetTransientVolumes()) == 0 {
		return
	}
	preimage := &AuditEffects{TransientVolumes: effects.GetTransientVolumes()}
	_, _ = digest.Write(preimage.MarshalDeterministicVT(nil)) // hash.Hash.Write never returns an error.
}

// LogCoordinates describes the sequence supplied by an individual log key.
type LogCoordinates struct {
	Sequence uint64
}

func (c LogCoordinates) ValidateSequence(stored uint64) error {
	if stored != 0 {
		return fmt.Errorf("log at key %d carries sequence %d", c.Sequence, stored)
	}

	return nil
}

// Restore fills the implicit sequence on a freshly decoded log.
func (c LogCoordinates) Restore(log *commonpb.Log) error {
	if err := c.ValidateSequence(log.GetSequence()); err != nil {
		return err
	}
	log.Sequence = c.Sequence

	return nil
}
