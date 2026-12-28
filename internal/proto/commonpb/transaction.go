package commonpb

import (
	"encoding/json/jsontext"

	"github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/adapter/json"
)

// NewTransaction creates a new Transaction with empty metadata.
func NewTransaction() *Transaction {
	return &Transaction{
		Metadata: map[string]*MetadataValue{},
	}
}

// WithPostings adds postings to Transaction.
func (tx *Transaction) WithPostings(postings ...*Posting) *Transaction {
	if tx == nil {
		tx = NewTransaction()
	}

	tx.Postings = append(tx.Postings, postings...)

	return tx
}

// WithID sets the ID of the transaction.
func (tx *Transaction) WithID(id uint64) *Transaction {
	if tx == nil {
		tx = NewTransaction()
	}

	tx.Id = id

	return tx
}

// WithTimestamp sets the timestamp of the transaction.
func (tx *Transaction) WithTimestamp(ts time.Time) *Transaction {
	if tx == nil {
		tx = NewTransaction()
	}

	tx.Timestamp = NewTimestamp(ts)

	return tx
}

// IsReverted returns true if the transaction is reverted.
func (tx *Transaction) IsReverted() bool {
	if tx == nil {
		return false
	}

	return tx.GetReverted() || tx.GetRevertedAt() != nil
}

// MarshalJSON implements json.Marshaler for Transaction.
func (tx *Transaction) MarshalJSON() ([]byte, error) {
	value, err := tx.jsonValue()
	if err != nil {
		return nil, err
	}

	return json.Marshal(value)
}

// MarshalJSONTo preserves request-scoped options through the public projection.
func (tx *Transaction) MarshalJSONTo(enc *jsontext.Encoder) error {
	value, err := tx.jsonValue()
	if err != nil {
		return err
	}

	return json.MarshalEncode(enc, value)
}

func (tx *Transaction) jsonValue() (any, error) {
	type Aux struct {
		Postings                []*Posting         `json:"postings"`
		Metadata                map[string]any     `json:"metadata"`
		Timestamp               *time.Time         `json:"timestamp,omitempty"`
		Reference               string             `json:"reference,omitempty"`
		ID                      uint64             `json:"id"`
		InsertedAt              *time.Time         `json:"insertedAt,omitempty"`
		UpdatedAt               *time.Time         `json:"updatedAt,omitempty"`
		RevertedAt              *time.Time         `json:"revertedAt,omitempty"`
		RevertedByTransactionID uint64             `json:"revertedByTransactionId,omitempty"`
		RevertsTransactionID    uint64             `json:"revertsTransactionId,omitempty"`
		Reverted                bool               `json:"reverted"`
		PostCommitVolumes       *PostCommitVolumes `json:"postCommitVolumes,omitempty"`
	}

	// Collections are emitted unconditionally and must never be null: the
	// OpenAPI schema types them as non-nullable and lists them in `required`.
	// GetPostings() and MetadataToHTTPMap() both return nil for an absent value,
	// so normalise here rather than in MetadataToAnyMap, which has 7 non-test
	// callers (this one included) whose payloads must not change.
	postings := tx.GetPostings()
	if postings == nil {
		postings = []*Posting{}
	}

	metadataMap := MetadataToHTTPMap(tx.GetMetadata())
	if metadataMap == nil {
		metadataMap = map[string]any{}
	}

	aux := Aux{
		Postings:                postings,
		Metadata:                metadataMap,
		Reference:               tx.GetReference(),
		ID:                      tx.GetId(),
		Reverted:                tx.IsReverted(),
		RevertedByTransactionID: tx.GetRevertedByTransaction(),
		RevertsTransactionID:    tx.GetRevertsTransaction(),
		PostCommitVolumes:       tx.GetPostCommitVolumes(),
	}

	if tx.GetTimestamp() != nil {
		t := tx.GetTimestamp().AsTime()
		aux.Timestamp = &t
	}

	if tx.GetInsertedAt() != nil {
		t := tx.GetInsertedAt().AsTime()
		aux.InsertedAt = &t
	}

	if tx.GetUpdatedAt() != nil {
		t := tx.GetUpdatedAt().AsTime()
		aux.UpdatedAt = &t
	}

	if tx.GetRevertedAt() != nil {
		t := tx.GetRevertedAt().AsTime()
		aux.RevertedAt = &t
	}

	return aux, nil
}
