package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// batchEffects accumulates the state changes of the orders already resolved in
// the current atomic batch, so a later order's Numscript resolution reads the
// same state the FSM will see (EN-1406 P1-1). The FSM applies batch orders
// sequentially against a single mutated WriteSet; admission mirrors that by
// layering these effects over the pre-batch Pebble snapshot. Every preceding
// *mutating* order contributes: CreateTransaction (script + postings + caller
// AccountMetadata), RevertTransaction (reversed-posting balance deltas), and
// account-targeted AddMetadata / DeleteMetadata.
//
// volumeDeltas holds cumulative input and output increments per volume key.
// metadataWrites holds the latest write per
// account-metadata key (a later order sees an earlier order's write), where a
// write is either a set (value, present) or a delete tombstone (deleted) so a
// following meta() resolves absent exactly as the FSM would after the delete.
//
// createdReferences and revertedTxs track the intra-batch effects that drive the
// FSM's skip decisions (matchOrderSkip), so admission predicts them with the
// same visibility the FSM has when it reaches each order: a reference a
// preceding order in the same batch registered, and a transaction a preceding
// revert marked reverted. Only SUCCESSFUL predecessors record here — a
// predecessor that would itself be skipped contributes nothing (see
// prepareOrderEffects), exactly as the FSM's dropped overlay leaves no
// reference/reverted marker behind.
type batchEffects struct {
	volumeDeltas      map[domain.VolumeKey]*domain.VolumeDelta
	metadataWrites    map[domain.MetadataKey]metadataWrite
	createdReferences map[domain.TransactionReferenceKey]struct{}
	revertedTxs       map[domain.TransactionKey]struct{}
}

// metadataWrite records the outcome of a preceding order's account-metadata
// mutation within the batch: either a set to value, or a deletion (deleted).
type metadataWrite struct {
	value   string
	deleted bool
}

func newBatchEffects() *batchEffects {
	return &batchEffects{
		volumeDeltas:      make(map[domain.VolumeKey]*domain.VolumeDelta),
		metadataWrites:    make(map[domain.MetadataKey]metadataWrite),
		createdReferences: make(map[domain.TransactionReferenceKey]struct{}),
		revertedTxs:       make(map[domain.TransactionKey]struct{}),
	}
}

// recordReference notes that a preceding create projects a transaction and
// reserves its reference in the view used to prepare later orders.
func (b *batchEffects) recordReference(key domain.TransactionReferenceKey) {
	b.createdReferences[key] = struct{}{}
}

func (b *batchEffects) hasReference(key domain.TransactionReferenceKey) bool {
	_, ok := b.createdReferences[key]

	return ok
}

// recordReverted notes that a preceding successful RevertTransaction marked a
// transaction reverted, so a later same-batch revert of the same tx is predicted
// to hit TRANSACTION_ALREADY_REVERTED — matching the FSM's reverted bitset once
// the earlier revert applies.
func (b *batchEffects) recordReverted(key domain.TransactionKey) {
	b.revertedTxs[key] = struct{}{}
}

// hasReverted reports whether a preceding same-batch revert already reverted the
// transaction.
func (b *batchEffects) hasReverted(key domain.TransactionKey) bool {
	_, ok := b.revertedTxs[key]

	return ok
}

// setMetadata records that a preceding order wrote value to an account-metadata
// key (last write within the batch wins).
func (b *batchEffects) setMetadata(key domain.MetadataKey, value string) {
	b.metadataWrites[key] = metadataWrite{value: value}
}

// deleteMetadata records that a preceding order deleted an account-metadata key,
// so a later meta() resolves absent even if the pre-batch snapshot holds a value.
func (b *batchEffects) deleteMetadata(key domain.MetadataKey) {
	b.metadataWrites[key] = metadataWrite{deleted: true}
}

func (b *batchEffects) addVolumeDeltas(deltas map[domain.VolumeKey]*domain.VolumeDelta) {
	for key, delta := range deltas {
		existing := b.volumeDeltas[key]
		if existing == nil {
			b.volumeDeltas[key] = delta

			continue
		}
		existing.Input.Add(&existing.Input, &delta.Input)
		existing.Output.Add(&existing.Output, &delta.Output)
	}
}

func (b *batchEffects) addAccountMetadata(ledger, account string, values map[string]*commonpb.MetadataValue) {
	accountKey := domain.AccountKey{LedgerName: ledger, Account: account}
	for key, value := range values {
		b.setMetadata(domain.MetadataKey{AccountKey: accountKey, Key: key}, commonpb.MetadataValueToString(value))
	}
}
