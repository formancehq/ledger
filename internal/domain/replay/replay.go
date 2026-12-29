package replay

import (
	"fmt"
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// ReplayLedgerLog updates expected state from a ledger log payload.
// date is the enclosing LedgerLog date, used for replayed index creation.
// transactionUpdatedAt is the update date stamped on an existing transaction,
// or nil when the order did not update one. The checker and backup restore
// pipeline share this replay implementation.
func ReplayLedgerLog(
	ledger string,
	seq uint64,
	payload *commonpb.LedgerLogPayload,
	date *commonpb.Timestamp,
	transactionUpdatedAt *commonpb.Timestamp,
	w Writer,
) error {
	switch p := payload.GetPayload().(type) {
	case *commonpb.LedgerLogPayload_AddedAccountType:
		if p.AddedAccountType != nil && p.AddedAccountType.GetAccountType() != nil {
			at := p.AddedAccountType.GetAccountType()
			if err := w.AddAccountType(ledger, at); err != nil {
				return fmt.Errorf("replaying added account type: %w", err)
			}
		}

	case *commonpb.LedgerLogPayload_RemovedAccountType:
		if p.RemovedAccountType != nil {
			if err := w.RemoveAccountType(ledger, p.RemovedAccountType.GetName()); err != nil {
				return fmt.Errorf("replaying removed account type: %w", err)
			}
		}

	case *commonpb.LedgerLogPayload_CreatedTransaction:
		if p.CreatedTransaction == nil || p.CreatedTransaction.GetTransaction() == nil {
			return nil
		}

		tx := p.CreatedTransaction.GetTransaction()
		if err := ApplyPostings(ledger, tx.GetPostings(), w); err != nil {
			return err
		}

		txCanonical := domain.TransactionKey{LedgerName: ledger, ID: tx.GetId()}.Bytes()

		if err := w.CreateTransaction(txCanonical, seq, tx.GetTimestamp(), tx.GetMetadata(), tx.GetPostings(), 0); err != nil {
			return fmt.Errorf("putting tx state for created tx %d: %w", tx.GetId(), err)
		}

		if ref := tx.GetReference(); ref != "" {
			if err := w.SetTransactionReference(ledger, ref, tx.GetId()); err != nil {
				return fmt.Errorf("putting reference for created tx %d: %w", tx.GetId(), err)
			}
		}

		for account, metadataMap := range p.CreatedTransaction.GetAccountMetadata() {
			if metadataMap != nil {
				for key, value := range metadataMap.GetValues() {
					mk := domain.MetadataKey{
						AccountKey: domain.AccountKey{
							LedgerName: ledger,
							Account:    account,
						},
						Key: key,
					}

					if value != nil {
						if err := w.SetMetadata(mk.Bytes(), value); err != nil {
							return fmt.Errorf("setting account metadata: %w", err)
						}
					}
				}
			}
		}

	case *commonpb.LedgerLogPayload_AccountMetadataUpdated:
		if p.AccountMetadataUpdated == nil {
			return nil
		}
		for account, metadataMap := range p.AccountMetadataUpdated.GetAccountMetadata() {
			if metadataMap == nil {
				continue
			}
			for key, value := range metadataMap.GetValues() {
				if value == nil {
					continue
				}
				mk := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Key: key}
				if err := w.SetMetadata(mk.Bytes(), value); err != nil {
					return fmt.Errorf("setting metadata-only account metadata: %w", err)
				}
			}
		}

	case *commonpb.LedgerLogPayload_RevertedTransaction:
		if p.RevertedTransaction == nil || p.RevertedTransaction.GetRevertTransaction() == nil {
			return nil
		}

		revertTx := p.RevertedTransaction.GetRevertTransaction()
		if err := ApplyPostings(ledger, revertTx.GetPostings(), w); err != nil {
			return err
		}

		origTxCanonical := domain.TransactionKey{LedgerName: ledger, ID: p.RevertedTransaction.GetRevertedTransactionId()}.Bytes()

		// The reverted_at stamped on the original is the compensating transaction's
		// timestamp (see processRevertTransaction); reconstruct it identically here.
		if err := w.SetRevertedBy(origTxCanonical, revertTx.GetId(), revertTx.GetTimestamp()); err != nil {
			return fmt.Errorf("putting revert marker for tx %d: %w", p.RevertedTransaction.GetRevertedTransactionId(), err)
		}

		if transactionUpdatedAt != nil {
			if err := w.SetTxUpdatedAt(origTxCanonical, transactionUpdatedAt); err != nil {
				return fmt.Errorf("setting updated_at for tx %d: %w", p.RevertedTransaction.GetRevertedTransactionId(), err)
			}
		}

		revertTxCanonical := domain.TransactionKey{LedgerName: ledger, ID: revertTx.GetId()}.Bytes()

		if err := w.CreateTransaction(revertTxCanonical, seq, revertTx.GetTimestamp(), revertTx.GetMetadata(), revertTx.GetPostings(), p.RevertedTransaction.GetRevertedTransactionId()); err != nil {
			return fmt.Errorf("putting tx state for revert tx %d: %w", revertTx.GetId(), err)
		}

		if ref := revertTx.GetReference(); ref != "" {
			if err := w.SetTransactionReference(ledger, ref, revertTx.GetId()); err != nil {
				return fmt.Errorf("putting reference for revert tx %d: %w", revertTx.GetId(), err)
			}
		}

	case *commonpb.LedgerLogPayload_SavedMetadata:
		if p.SavedMetadata == nil || p.SavedMetadata.GetTarget() == nil {
			return nil
		}

		switch target := p.SavedMetadata.GetTarget().GetTarget().(type) {
		case *commonpb.Target_Account:
			if len(p.SavedMetadata.GetMetadata()) > 0 {
				for key, value := range p.SavedMetadata.GetMetadata() {
					mk := domain.MetadataKey{
						AccountKey: domain.AccountKey{
							LedgerName: ledger,
							Account:    target.Account.GetAddr(),
						},
						Key: key,
					}

					if value != nil {
						if err := w.SetMetadata(mk.Bytes(), value); err != nil {
							return fmt.Errorf("setting metadata: %w", err)
						}
					}
				}
			}
		case *commonpb.Target_TransactionId:
			if len(p.SavedMetadata.GetMetadata()) > 0 {
				txCanonical := domain.TransactionKey{LedgerName: ledger, ID: target.TransactionId}.Bytes()

				if err := w.SaveTxMetadata(txCanonical, p.SavedMetadata.GetMetadata(), transactionUpdatedAt); err != nil {
					return fmt.Errorf("saving tx metadata for tx %d: %w", target.TransactionId, err)
				}
			}
		}

	case *commonpb.LedgerLogPayload_DeletedMetadata:
		if p.DeletedMetadata == nil || p.DeletedMetadata.GetTarget() == nil {
			return nil
		}

		switch target := p.DeletedMetadata.GetTarget().GetTarget().(type) {
		case *commonpb.Target_Account:
			mk := domain.MetadataKey{
				AccountKey: domain.AccountKey{
					LedgerName: ledger,
					Account:    target.Account.GetAddr(),
				},
				Key: p.DeletedMetadata.GetKey(),
			}

			if err := w.DeleteMetadata(mk.Bytes()); err != nil {
				return fmt.Errorf("deleting metadata: %w", err)
			}
		case *commonpb.Target_TransactionId:
			txCanonical := domain.TransactionKey{LedgerName: ledger, ID: target.TransactionId}.Bytes()

			if err := w.DeleteTxMetadata(txCanonical, p.DeletedMetadata.GetKey(), transactionUpdatedAt); err != nil {
				return fmt.Errorf("deleting tx metadata for tx %d: %w", target.TransactionId, err)
			}
		}

	case *commonpb.LedgerLogPayload_SetMetadataFieldType:
		if l := p.SetMetadataFieldType; l != nil {
			if err := w.SetMetadataFieldType(ledger, l.GetTargetType(), l.GetKey(), l.GetType()); err != nil {
				return fmt.Errorf("replaying set metadata field type: %w", err)
			}
		}
	case *commonpb.LedgerLogPayload_RemovedMetadataFieldType:
		if l := p.RemovedMetadataFieldType; l != nil {
			if err := w.RemoveMetadataFieldType(ledger, l.GetTargetType(), l.GetKey()); err != nil {
				return fmt.Errorf("replaying removed metadata field type: %w", err)
			}

			// The cascade: the log names the index the removal dropped, so
			// the registry row is deleted from the log alone.
			if dropped := l.GetDroppedIndex(); dropped != nil {
				if err := w.DropIndex(ledger, dropped); err != nil {
					return fmt.Errorf("replaying removed field's dropped index: %w", err)
				}
			}
		}
	case *commonpb.LedgerLogPayload_FillGap:
		// The log carries only the original v2 id; the skipped transaction
		// ids live on the MirrorFillGap order. The checker derives their
		// boundary effects by replaying the chain-verified orders in an isolated FSM.
	case *commonpb.LedgerLogPayload_CreateIndex:
		if l := p.CreateIndex; l != nil && l.GetId() != nil {
			if err := w.CreateIndex(ledger, l.GetId(), date); err != nil {
				return fmt.Errorf("replaying created index: %w", err)
			}
		}
	case *commonpb.LedgerLogPayload_DropIndex:
		if l := p.DropIndex; l != nil && l.GetId() != nil {
			if err := w.DropIndex(ledger, l.GetId()); err != nil {
				return fmt.Errorf("replaying dropped index: %w", err)
			}
		}
	case *commonpb.LedgerLogPayload_UpdatedDefaultEnforcementMode:
		if p.UpdatedDefaultEnforcementMode == nil {
			return nil
		}

		if err := w.SetDefaultEnforcementMode(ledger, p.UpdatedDefaultEnforcementMode.GetEnforcementMode()); err != nil {
			return fmt.Errorf("replaying default enforcement mode: %w", err)
		}
	}

	return nil
}

// ApplyPostings applies postings to the writer as volume deltas.
func ApplyPostings(
	ledger string,
	postings []*commonpb.Posting,
	w Writer,
) error {
	for _, posting := range postings {
		amount := posting.GetAmount().ToBigInt()
		color := posting.GetColor()

		sourceKey := domain.VolumeKey{
			AccountKey: domain.AccountKey{
				LedgerName: ledger,
				Account:    posting.GetSource(),
			},
			Asset: posting.GetAsset(),
			Color: color,
		}

		if err := w.AddVolumeDelta(sourceKey.Bytes(), big.NewInt(0), amount); err != nil {
			return fmt.Errorf("adding source volume delta: %w", err)
		}

		destKey := domain.VolumeKey{
			AccountKey: domain.AccountKey{
				LedgerName: ledger,
				Account:    posting.GetDestination(),
			},
			Asset: posting.GetAsset(),
			Color: color,
		}

		if err := w.AddVolumeDelta(destKey.Bytes(), amount, big.NewInt(0)); err != nil {
			return fmt.Errorf("adding dest volume delta: %w", err)
		}
	}

	return nil
}
