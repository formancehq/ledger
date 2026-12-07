package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/application/check/scratch"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	replayPrefixTransactionMetadata = 'x'
	replayPrefixTransactionPosting  = 'z'
	maxInlineTransactionPostings    = 64
	maxInlinePostingBytes           = 64 << 10
	replayTransactionTag            = 0
)

// Transaction scratch rows hold the base state and one row per metadata
// field. Repeated writes to a field overwrite its row instead of appending
// to a merge chain. The canonical transaction key has a fixed length.
func transactionMetadataPrefix(txKey []byte) []byte {
	return replayKey(replayPrefixTransactionMetadata, txKey)
}

func decodeReplayTransaction(key, raw []byte) (*commonpb.TransactionState, bool, error) {
	if len(raw) == 0 || raw[0] != replayTransactionTag {
		return nil, false, fmt.Errorf("malformed replay transaction tag at key %x", key)
	}
	var state commonpb.TransactionState
	if err := state.UnmarshalVT(raw[1:]); err != nil {
		return nil, false, fmt.Errorf("unmarshaling replay transaction at key %x: %w", key, err)
	}

	return &state, true, nil
}

func (s *replayStore) transactionBase(txKey []byte) (*commonpb.TransactionState, error) {
	raw, found, err := s.db.Get(replayKey(replayPrefixTransaction, txKey))
	if err != nil {
		return nil, fmt.Errorf("reading replay transaction: %w", err)
	}
	if !found {
		return nil, nil
	}

	state, _, err := decodeReplayTransaction(txKey, raw)

	return state, err
}

func (s *replayStore) saveTransactionBase(txKey []byte, state *commonpb.TransactionState) error {
	raw, err := state.MarshalVT()
	if err != nil {
		return fmt.Errorf("encoding replay transaction: %w", err)
	}

	return s.db.Set(replayKey(replayPrefixTransaction, txKey), append([]byte{replayTransactionTag}, raw...))
}

func (s *replayStore) CreateTransaction(txKey []byte, seq uint64, timestamp *commonpb.Timestamp, metadata map[string]*commonpb.MetadataValue, postings []*commonpb.Posting, reverts uint64) error {
	base, err := s.transactionBase(txKey)
	if err != nil {
		return err
	}
	// A corrupt fallback log can repeat a creation at the same identity.
	// Preserve the older fold's treatment of omitted fields in that case.
	replacing := base != nil
	if base == nil {
		base = &commonpb.TransactionState{}
	}
	base.CreatedByLog, base.RevertsTransaction = seq, reverts
	if timestamp != nil {
		base.Timestamp = &commonpb.Timestamp{Data: timestamp.GetData()}
	}
	if len(postings) != 0 {
		if err := s.replaceTransactionPostings(txKey, base, postings, replacing); err != nil {
			return err
		}
	}
	if err := s.saveTransactionBase(txKey, base); err != nil {
		return err
	}
	if len(metadata) == 0 {
		return nil
	}

	if replacing {
		prefix := transactionMetadataPrefix(txKey)
		if err := s.db.DeleteRange(prefix, dal.PrefixUpperBound(prefix)); err != nil {
			return fmt.Errorf("replacing initial transaction metadata: %w", err)
		}
	}

	return s.writeTransactionMetadata(txKey, metadata)
}

// Keep small posting lists inline, but never serialize the whole list when
// it is large. Ordinal keys preserve the original order and duplicates.
func (s *replayStore) replaceTransactionPostings(txKey []byte, base *commonpb.TransactionState, postings []*commonpb.Posting, replacing bool) error {
	prefix := replayKey(replayPrefixTransactionPosting, txKey)
	if replacing {
		if err := s.db.DeleteRange(prefix, dal.PrefixUpperBound(prefix)); err != nil {
			return fmt.Errorf("replacing replay postings: %w", err)
		}
	}
	inline := len(postings) <= maxInlineTransactionPostings
	if inline {
		remaining := maxInlinePostingBytes
		for _, posting := range postings {
			size := posting.SizeVT()
			if size > remaining {
				inline = false

				break
			}
			remaining -= size
		}
	}
	if inline {
		base.Postings = postings

		return nil
	}

	base.Postings = nil
	for i, posting := range postings {
		data, err := posting.MarshalVT()
		if err != nil {
			return fmt.Errorf("encoding replay posting: %w", err)
		}
		key := binary.BigEndian.AppendUint64(prefix, uint64(i))
		if err := s.db.Set(key, data); err != nil {
			return fmt.Errorf("storing replay posting: %w", err)
		}
	}

	return nil
}

func (s *replayStore) SetRevertedBy(txKey []byte, revertTxID uint64, revertedAt *commonpb.Timestamp) error {
	base, err := s.transactionBase(txKey)
	if err != nil {
		return err
	}
	if base == nil {
		base = &commonpb.TransactionState{}
	}
	base.RevertedByTransaction = revertTxID
	if revertedAt != nil {
		base.RevertedAt = &commonpb.Timestamp{Data: revertedAt.GetData()}
	}

	return s.saveTransactionBase(txKey, base)
}

func (s *replayStore) ensureTransactionBase(txKey []byte) error {
	key := replayKey(replayPrefixTransaction, txKey)
	found, err := s.db.Has(key)
	if err != nil {
		return fmt.Errorf("checking replay transaction presence: %w", err)
	}
	if !found {
		// Historically even a metadata mutation on an unknown transaction
		// produced a row. It remains evidence in the projection comparison.
		return s.db.Set(key, []byte{replayTransactionTag})
	}

	return nil
}

func (s *replayStore) SaveTxMetadata(txKey []byte, metadata map[string]*commonpb.MetadataValue) error {
	if len(metadata) == 0 {
		return nil
	}
	if err := s.ensureTransactionBase(txKey); err != nil {
		return err
	}

	return s.writeTransactionMetadata(txKey, metadata)
}

func (s *replayStore) writeTransactionMetadata(txKey []byte, metadata map[string]*commonpb.MetadataValue) error {
	for field, value := range metadata {
		raw, err := value.MarshalVT()
		if err != nil {
			return fmt.Errorf("encoding replay transaction metadata: %w", err)
		}
		if err := s.db.Set(append(transactionMetadataPrefix(txKey), field...), raw); err != nil {
			return fmt.Errorf("writing replay transaction metadata: %w", err)
		}
	}

	return nil
}

func (s *replayStore) DeleteTxMetadata(txKey []byte, field string) error {
	if err := s.ensureTransactionBase(txKey); err != nil {
		return err
	}

	return s.db.Delete(append(transactionMetadataPrefix(txKey), field...))
}

// A single cursor follows the transaction join in key order. Compare
// metadata one field at a time; never reconstruct the expected metadata map.
type transactionFieldScan struct {
	rows  *scratch.Iterator
	valid bool
}

func (s *transactionFieldScan) equalMetadata(ctx context.Context, txKey []byte, actual map[string]*commonpb.MetadataValue) (bool, error) {
	prefix := transactionMetadataPrefix(txKey)
	if s.valid && bytes.Compare(s.rows.Key(), prefix) < 0 {
		s.valid = s.rows.SeekGE(prefix)
	}

	exact, count := true, 0
	for s.valid && bytes.HasPrefix(s.rows.Key(), prefix) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		field := string(s.rows.Key()[len(prefix):])
		raw, err := s.rows.ValueAndErr()
		if err != nil {
			return false, fmt.Errorf("reading replay transaction metadata %q: %w", field, err)
		}
		var expected commonpb.MetadataValue
		if err := expected.UnmarshalVT(raw); err != nil {
			return false, fmt.Errorf("decoding replay transaction metadata %q: %w", field, err)
		}
		value, found := actual[field]
		exact = exact && found && proto.Equal(&expected, value)
		count++
		s.valid = s.rows.Next()
	}
	if err := s.rows.Error(); err != nil {
		return false, fmt.Errorf("advancing replay transaction metadata scan: %w", err)
	}

	return exact && count == len(actual), nil
}

// equalPostings walks any spilled rows without rebuilding a posting slice.
// A scratch list is either inline or external, never both.
func (s *transactionFieldScan) equalPostings(ctx context.Context, txKey []byte, actual, inline []*commonpb.Posting) (bool, error) {
	prefix := replayKey(replayPrefixTransactionPosting, txKey)
	if s.valid && bytes.Compare(s.rows.Key(), prefix) < 0 {
		s.valid = s.rows.SeekGE(prefix)
	}
	if err := s.rows.Error(); err != nil {
		return false, fmt.Errorf("seeking replay transaction postings: %w", err)
	}
	if !s.valid || !bytes.HasPrefix(s.rows.Key(), prefix) {
		return slices.EqualFunc(actual, inline, func(a, b *commonpb.Posting) bool { return proto.Equal(a, b) }), nil
	}
	if len(inline) != 0 {
		return false, errors.New("replay postings present inline and on disk")
	}

	exact, count := true, 0
	for s.valid && bytes.HasPrefix(s.rows.Key(), prefix) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		suffix := s.rows.Key()[len(prefix):]
		if len(suffix) != 8 || binary.BigEndian.Uint64(suffix) != uint64(count) {
			return false, fmt.Errorf("invalid replay posting position at index %d", count)
		}
		raw, err := s.rows.ValueAndErr()
		if err != nil {
			return false, fmt.Errorf("reading replay posting %d: %w", count, err)
		}
		var expected commonpb.Posting
		if err := expected.UnmarshalVT(raw); err != nil {
			return false, fmt.Errorf("decoding replay posting %d: %w", count, err)
		}
		exact = exact && count < len(actual) && proto.Equal(actual[count], &expected)
		count++
		s.valid = s.rows.Next()
	}
	if err := s.rows.Error(); err != nil {
		return false, fmt.Errorf("advancing replay posting scan: %w", err)
	}

	return exact && count == len(actual), nil
}
