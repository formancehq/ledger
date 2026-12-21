package indexbuilder

import (
	"bytes"
	"fmt"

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
	expected := make(map[cell]struct{})
	for _, posting := range txn.GetPostings() {
		expected[cell{posting.GetSource(), posting.GetAsset(), posting.GetColor()}] = struct{}{}
		expected[cell{posting.GetDestination(), posting.GetAsset(), posting.GetColor()}] = struct{}{}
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
			reverse := bytes.Clone(readstore.BalanceReverseMapKeyV(kb, ledger, account, field, current))
			old, err := b.reverseMapValue(reverse)
			if err != nil {
				return err
			}
			encoded := readstore.EncodeBalance(nil, value)
			if err := b.wb.ReplaceMetadataIndexV(kb, reverse, ledger, readstore.NamespaceBalance, field, current, encoded, old, []byte(account)); err != nil {
				return err
			}
		}
	}

	return nil
}

// deleteBalanceIndexes clears all assets, colors and versions at one lifecycle
// boundary, including the reverse-map overlay's uncommitted values.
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
