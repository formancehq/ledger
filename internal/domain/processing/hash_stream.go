package processing

import (
	"encoding/binary"
	"hash"

	"github.com/zeebo/blake3"
	"github.com/zeebo/xxh3"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// NewAuditStreamHash creates an incremental audit hasher. Feed it the same
// canonical bytes as HashGenerator.Compute: payload chunks followed by the
// preceding digest. Unknown algorithm numbers retain the BLAKE3 fallback.
func NewAuditStreamHash(algorithm commonpb.HashAlgorithm, auditKey string) hash.Hash {
	switch algorithm {
	case commonpb.HashAlgorithm_HASH_ALGORITHM_XXH3:
		return auditXXH3Stream{Hasher: xxh3.NewSeed(newXXH3HashGenerator(auditKey).seed)}
	default:
		key := deriveBLAKE3AuditKey(auditKey)
		h, _ := blake3.NewKeyed(key[:]) // A 32-byte key is always accepted.

		return h
	}
}

type auditXXH3Stream struct{ *xxh3.Hasher }

func (s auditXXH3Stream) Sum(buf []byte) []byte {
	h := s.Sum128()

	return binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(buf, h.Lo), h.Hi)
}

func (s auditXXH3Stream) Size() int { return 16 }
