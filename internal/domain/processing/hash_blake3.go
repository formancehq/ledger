package processing

import (
	"sync"

	"github.com/zeebo/blake3"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// blake3AuditKeyContext domain-separates the BLAKE3 audit-hash key from
// the XXH3 derivation and any future per-cluster keys. The "v1" suffix
// reserves room for key rotation should the derivation ever change.
const blake3AuditKeyContext = "audit-hash:blake3:v1:"

type blake3HashGenerator struct {
	key  [32]byte
	pool sync.Pool
}

func newBLAKE3HashGenerator(auditKey string) *blake3HashGenerator {
	g := &blake3HashGenerator{
		key: deriveBLAKE3AuditKey(auditKey),
	}
	g.pool.New = func() any {
		// NewKeyed only errors on key-length mismatch, impossible here
		// because g.key is a [32]byte and Sum256 always produces 32 bytes.
		h, _ := blake3.NewKeyed(g.key[:])

		return h
	}

	return g
}

func deriveBLAKE3AuditKey(auditKey string) [32]byte {
	return blake3.Sum256([]byte(blake3AuditKeyContext + auditKey))
}

func (g *blake3HashGenerator) Compute(buf []byte, lastHash []byte, slices [][]byte) ([]byte, []byte) {
	buf = serializeAuditPayload(buf, lastHash, slices)

	hasher := g.pool.Get().(*blake3.Hasher)
	hasher.Reset()
	_, _ = hasher.Write(buf)
	var out [32]byte
	sum := hasher.Sum(out[:0])
	g.pool.Put(hasher)

	return buf, sum
}

func (g *blake3HashGenerator) Algorithm() commonpb.HashAlgorithm {
	return commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3
}
