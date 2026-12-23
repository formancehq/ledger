package indexbuilder

import (
	"fmt"
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// indexBalances projects immutable post-commit volumes, never primary volume
// cells. Initial builds are replay-only: writing newer live values into pending
// before replay would deposit false transitions at historical sequence numbers.
func (b *Builder) indexBalances(kb *dal.KeyBuilder, cfg *ledgerIndexConfig, ledger string, txn *commonpb.Transaction) error {
	if !cfg.isAccountBuiltinIndexed(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE) {
		return nil
	}
	canonical := indexes.Canonical(indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE))
	current, pending := b.versionFor(ledger, canonical)
	if current == 0 && pending != 0 {
		if !cfg.balanceReplay {
			return nil
		}
		current = pending
	}
	if current == 0 {
		return fmt.Errorf("invariant: active balance index without an allocated version for %s", ledger)
	}
	if len(txn.GetPostings()) > 0 && txn.GetPostCommitVolumes() == nil {
		return fmt.Errorf("invariant: balance indexing transaction %d without post-commit volumes", txn.GetId())
	}
	type cell struct{ account, asset, color string }
	deltas := make(map[cell]*big.Int)
	accumulate := func(key cell, amount *big.Int, subtract bool) {
		if deltas[key] == nil {
			deltas[key] = new(big.Int)
		}
		if subtract {
			deltas[key].Sub(deltas[key], amount)
		} else {
			deltas[key].Add(deltas[key], amount)
		}
	}
	for _, posting := range txn.GetPostings() {
		amount := posting.GetAmount().ToBigInt()
		accumulate(cell{posting.GetSource(), posting.GetAsset(), posting.GetColor()}, amount, true)
		accumulate(cell{posting.GetDestination(), posting.GetAsset(), posting.GetColor()}, amount, false)
	}
	expected := make(map[cell]struct{}, len(deltas))
	for key := range deltas {
		expected[key] = struct{}{}
	}
	for account, entries := range txn.GetPostCommitVolumes().GetVolumesByAccount() {
		for _, entry := range entries.GetVolumes() {
			key := cell{account, entry.GetAsset(), entry.GetColor()}
			if _, ok := expected[key]; !ok {
				return fmt.Errorf("invariant: unexpected or duplicate balance snapshot cell %v", key)
			}
			delete(expected, key)
		}
	}
	if len(expected) != 0 {
		return fmt.Errorf("invariant: incomplete balance snapshot for transaction %d", txn.GetId())
	}
	for account, entries := range txn.GetPostCommitVolumes().GetVolumesByAccount() {
		for _, entry := range entries.GetVolumes() {
			base, precision := domain.ParseAssetPrecision(entry.GetAsset())
			value, err := entry.GetVolumes().Balance()
			if err != nil {
				return err
			}
			field := readstore.BalanceIndexField(base, precision, entry.GetColor())
			previous := new(big.Int).Sub(value, deltas[cell{account, entry.GetAsset(), entry.GetColor()}])
			if err := b.wb.WriteBalanceIndexV(kb, ledger, account, field, current, previous, value); err != nil {
				return err
			}
		}
	}

	return nil
}

// deleteBalanceIndexes clears all assets, colors and versions at one lifecycle
// boundary, including reverse-map bookkeeping left by the lookup-based builder.
func (b *Builder) deleteBalanceIndexes(ledger string) error {
	for _, zone := range []byte{readstore.PrefixMetadataIndex, readstore.PrefixEntityExists, readstore.PrefixReverseMap} {
		prefix := b.kb.Reset().PutByte(zone).PutLedgerNameFixed(ledger).PutNamespace(readstore.NamespaceBalance).Consume()
		if zone == readstore.PrefixReverseMap {
			if err := b.wb.DeleteReverseMapRange(prefix, dal.PrefixUpperBound(prefix)); err != nil {
				return err
			}
		} else if err := deleteReadStoreRange(b.wb.Batch(), prefix); err != nil {
			return err
		}
	}

	return nil
}
