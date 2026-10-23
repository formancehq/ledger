package replay

import (
	"math/big"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// Writer abstracts the state mutations performed during log replay.
// Implementations include the Checker's merge-operator-based replayStore
// and the backup restore's attribute writer.
type Writer interface {
	AddVolumeDelta(canonicalKey []byte, inputDelta, outputDelta *big.Int) error
	GetVolume(canonicalKey []byte) (*raftcmdpb.VolumePair, error)
	DeleteVolume(canonicalKey []byte) error
	MoveVolume(oldKey, newKey []byte) error
	SetMetadata(canonicalKey []byte, value *ledgerpb.MetadataValue) error
	DeleteMetadata(canonicalKey []byte) error
	MoveMetadata(oldKey, newKey []byte) error
	CreateTransaction(canonicalKey []byte, seq uint64, timestamp *ledgerpb.Timestamp, metadata map[string]*ledgerpb.MetadataValue, postings []*ledgerpb.Posting, revertsTransaction uint64) error
	SetTransactionReference(ledgerName, reference string, txID uint64) error
	SetRevertedBy(canonicalKey []byte, revertTxID uint64, revertedAt *commonpb.Timestamp) error
	// A non-nil updatedAt is stamped only when the save adds a key or changes
	// a value, and only when the delete removes an existing key.
	SaveTxMetadata(canonicalKey []byte, metadata map[string]*commonpb.MetadataValue, updatedAt *commonpb.Timestamp) error
	DeleteTxMetadata(canonicalKey []byte, key string, updatedAt *commonpb.Timestamp) error
	SetTxUpdatedAt(canonicalKey []byte, updatedAt *commonpb.Timestamp) error
	// Schema declarations are keyed by ledger (they live on LedgerInfo), not by
	// a canonical attribute key.
	SetMetadataFieldType(ledger string, target ledgerpb.TargetType, key string, fieldType ledgerpb.MetadataType) error
	RemoveMetadataFieldType(ledger string, target ledgerpb.TargetType, key string) error
	// Index registry rows live in the SubAttrIndex attribute zone, keyed by
	// (ledger, IndexID). The removal cascade carries the dropped id on the
	// RemovedMetadataFieldType log, so ReplayLedgerLog routes it through
	// DropIndex with no schema lookup.
	CreateIndex(ledger string, id *ledgerpb.IndexID, createdAt *ledgerpb.Timestamp) error
	DropIndex(ledger string, id *ledgerpb.IndexID) error
	// Account types also live on LedgerInfo and are keyed by ledger.
	AddAccountType(ledger string, accountType *ledgerpb.AccountType) error
	RemoveAccountType(ledger string, name string) error
	// The default enforcement mode lives on LedgerInfo as well.
	SetDefaultEnforcementMode(ledger string, mode ledgerpb.ChartEnforcementMode) error
}
