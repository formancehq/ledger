package numscript

import (
	"bytes"
	"context"
	"encoding/binary"
	"sort"

	"github.com/zeebo/xxh3"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
)

// CheckpointStore binds the distinct inputs encountered by dependency
// resolution. A digest is stored only when a query batch introduces a new key.
// Apply compares new-key digests and checks repeated values before the
// resolver can request another batch.
type CheckpointStore struct {
	inner         numscriptlib.Store
	records       map[checkpointKey]string
	expected      [][]byte
	checkpoints   [][]byte
	force         bool
	readAttempted bool
}

type checkpointKey struct {
	metadata bool
	account  string
	asset    string
	color    string
	scope    string
	key      string
}

// distinctHasher preserves the length-delimited encoding used by the BLAKE3
// experiment while testing an eight-byte truncation of XXH3-128.
type distinctHasher struct{ h *xxh3.Hasher128 }

func (h distinctHasher) WriteStringField(value string) {
	var length [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(length[:], uint64(len(value)))
	_, _ = h.h.Write(length[:n])
	_, _ = h.h.WriteString(value)
}

func (h distinctHasher) WriteCount(count int) {
	var encoded [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(encoded[:], uint64(count)) // #nosec G115 -- Query counts are nonnegative.
	_, _ = h.h.Write(encoded[:n])
}

func (h distinctHasher) Sum() []byte { return h.h.Sum(nil)[:8] }

func NewCheckpointStore(inner numscriptlib.Store, expected [][]byte, force bool) *CheckpointStore {
	return &CheckpointStore{inner: inner, records: make(map[checkpointKey]string), expected: expected, force: force}
}

func (s *CheckpointStore) MutableReadAttempted() bool { return s.readAttempted }

func (s *CheckpointStore) GetBalances(ctx context.Context, query numscriptlib.BalanceQuery) (numscriptlib.Balances, error) {
	if !s.force {
		s.readAttempted = true
	}
	rows, err := s.inner.GetBalances(ctx, query)
	if err != nil {
		return nil, err
	}
	// NewStore returns one row per query item, in query order. RecordingStore
	// forwards that order unchanged. A mismatch is an invalid adapter result.
	if len(rows) != len(query) {
		return nil, &domain.ErrInvalidExecutionPlan{Reason_: "Numscript balance query returned the wrong row count"}
	}
	newKey := false
	for i, item := range query {
		row := rows[i]
		if row.Account != item.Account || row.Asset != item.Asset || row.Color != item.Color || row.Scope != item.Scope {
			return nil, &domain.ErrInvalidExecutionPlan{Reason_: "Numscript balance query returned a mismatched row"}
		}
		amount := "0"
		if row.Amount != nil {
			amount = row.Amount.String()
		}
		added, err := s.record(checkpointKey{account: item.Account, asset: item.Asset, color: item.Color, scope: item.Scope}, amount)
		if err != nil {
			return nil, err
		}
		newKey = newKey || added
	}
	if err := s.checkpoint(newKey); err != nil {
		return nil, err
	}

	return rows, nil
}

func (s *CheckpointStore) GetAccountsMetadata(ctx context.Context, query numscriptlib.MetadataQuery) (numscriptlib.AccountsMetadata, error) {
	s.readAttempted = true
	rows, err := s.inner.GetAccountsMetadata(ctx, query)
	if err != nil {
		return nil, err
	}
	rowIndex := 0
	newKey := false
	for _, item := range query {
		for _, key := range item.Keys {
			value := metadataAbsentSentinel
			if rowIndex < len(rows) {
				row := rows[rowIndex]
				if row.Account == item.Account && row.Scope == item.Scope && row.Key == key {
					value = row.Value
					rowIndex++
				}
			}
			added, err := s.record(checkpointKey{metadata: true, account: item.Account, scope: item.Scope, key: key}, value)
			if err != nil {
				return nil, err
			}
			newKey = newKey || added
		}
	}
	if rowIndex != len(rows) {
		return nil, &domain.ErrInvalidExecutionPlan{Reason_: "Numscript metadata query returned an unmatched row"}
	}
	if err := s.checkpoint(newKey); err != nil {
		return nil, err
	}

	return rows, nil
}

func (s *CheckpointStore) record(key checkpointKey, value string) (bool, error) {
	if previous, exists := s.records[key]; exists {
		if previous != value {
			if s.expected != nil {
				return false, domain.ErrStaleInputsResolution
			}

			return false, &domain.ErrInvalidExecutionPlan{Reason_: "Numscript resolution read one key with different values"}
		}

		return false, nil
	}
	s.records[key] = value

	return true, nil
}

func (s *CheckpointStore) digest() []byte {
	keys := make([]checkpointKey, 0, len(s.records))
	for key := range s.records {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.metadata != b.metadata {
			return !a.metadata
		}
		if a.account != b.account {
			return a.account < b.account
		}
		if a.asset != b.asset {
			return a.asset < b.asset
		}
		if a.color != b.color {
			return a.color < b.color
		}
		if a.scope != b.scope {
			return a.scope < b.scope
		}

		return a.key < b.key
	})
	h := distinctHasher{h: xxh3.New128()}
	h.WriteStringField("numscript-distinct-inputs-xxh3-128-truncated-64-v1")
	h.WriteCount(len(keys))
	for _, key := range keys {
		if key.metadata {
			h.WriteStringField("metadata")
		} else {
			h.WriteStringField("balance")
		}
		h.WriteStringField(key.account)
		h.WriteStringField(key.asset)
		h.WriteStringField(key.color)
		h.WriteStringField(key.scope)
		h.WriteStringField(key.key)
		h.WriteStringField(s.records[key])
	}

	return h.Sum()
}

func (s *CheckpointStore) checkpoint(newKey bool) error {
	if !newKey {
		// record already compared every repeated key's value with the value
		// seen earlier in this resolution. The set digest cannot have changed.
		return nil
	}
	digest := s.digest()
	if s.expected != nil {
		index := len(s.checkpoints)
		if index >= len(s.expected) || !bytes.Equal(digest, s.expected[index]) {
			return domain.ErrStaleInputsResolution
		}
	}
	s.checkpoints = append(s.checkpoints, digest)

	return nil
}

func (s *CheckpointStore) Checkpoints() [][]byte { return s.checkpoints }

func (s *CheckpointStore) Complete() error {
	if s.expected != nil && len(s.checkpoints) != len(s.expected) {
		return domain.ErrStaleInputsResolution
	}

	return nil
}
