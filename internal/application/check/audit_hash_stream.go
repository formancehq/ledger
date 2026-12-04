package check

import (
	"context"
	"hash"

	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// Keep a small fast path for authenticated replay without allowing a damaged
// parent to make the checker retain an arbitrarily large group of items.
const auditItemBufferBytes = 4 << 20

type auditHashStream struct {
	key        string
	blake3     hash.Hash
	xxh3       hash.Hash
	itemHeader [16]byte
	digest     [32]byte
}

func (s *auditHashStream) hasher(version uint32) hash.Hash {
	// Historical unknown version numbers use BLAKE3. Key by the effective
	// algorithm so varied physical enum values never grow a cache.
	if version == uint32(commonpb.HashAlgorithm_HASH_ALGORITHM_XXH3) {
		if s.xxh3 == nil {
			s.xxh3 = processing.NewAuditStreamHash(commonpb.HashAlgorithm_HASH_ALGORITHM_XXH3, s.key)
		}

		return s.xxh3
	}
	if s.blake3 == nil {
		s.blake3 = processing.NewAuditStreamHash(commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3, s.key)
	}

	return s.blake3
}

// read hashes a whole item group before the checker uses it as proposal input.
// The digest is borrowed until the next call. When buffered is false, the
// caller may read the entire group again only after authentication succeeds.
func (s *auditHashStream) read(ctx context.Context, rows *auditItemStream, entry *auditpb.AuditEntry, header, previous []byte) (items []*auditpb.AuditItem, digest []byte, buffered bool, err error) {
	h := s.hasher(entry.GetHashVersion())
	h.Reset()
	_, _ = h.Write(header) // hash.Hash.Write never returns an error.
	remaining := auditItemBufferBytes
	buffered = true
	err = rows.Visit(entry.GetSequence(), func(item *auditpb.AuditItem) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.itemHeader = state.BuildPerItemPayloadHeader(item)
		_, _ = h.Write(s.itemHeader[:])           // hash.Hash.Write never returns an error.
		_, _ = h.Write(item.GetSerializedOrder()) // hash.Hash.Write never returns an error.
		if buffered {
			// Charge the protobuf row, its object and its slice entry.
			remaining -= item.SizeVT() + 80
			if remaining >= 0 {
				items = append(items, item)
			} else {
				items = nil
				buffered = false
			}
		}

		return nil
	})
	if err != nil {
		return nil, nil, false, err
	}
	_, _ = h.Write(previous) // hash.Hash.Write never returns an error.

	return items, h.Sum(s.digest[:0]), buffered, nil
}
