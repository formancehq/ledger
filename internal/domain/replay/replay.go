package replay

import (
	"fmt"
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// ReplayLedgerLog updates expected state in the writer based on a ledger log payload.
// date is the enclosing LedgerLog's date — the apply-time effective date a
// replayed CreateIndex stamps on its registry row.
// transactionUpdatedAt is the updated_at the log's order stamped on the
// existing transaction it changed, or nil when it stamped none.
// rawLedgerTypes tracks the raw account type map for add/remove mutations.
// ledgerAccountTypes tracks pre-compiled account types for ephemeral purge simulation.
//
// Extracted from internal/application/check/checker.go for reuse across
// the integrity checker and the backup restore pipeline.
func ReplayLedgerLog(
	ledger string,
	seq uint64,
	payload *commonpb.LedgerLogPayload,
	date *commonpb.Timestamp,
	transactionUpdatedAt *commonpb.Timestamp,
	w Writer,
	rawLedgerTypes map[string]map[string]*commonpb.AccountType,
	ledgerAccountTypes map[string][]accounttype.CompiledType,
	ephemeralPurgeBuffer *EphemeralPurgeBuffer,
) error {
	switch p := payload.GetPayload().(type) {
	case *commonpb.LedgerLogPayload_AddedAccountType:
		if p.AddedAccountType != nil && p.AddedAccountType.GetAccountType() != nil {
			at := p.AddedAccountType.GetAccountType()
			types := rawLedgerTypes[ledger]
			if types == nil {
				types = make(map[string]*commonpb.AccountType)
				rawLedgerTypes[ledger] = types
			}

			types[at.GetName()] = at
			ledgerAccountTypes[ledger] = accounttype.CompileTypes(types)

			if err := w.AddAccountType(ledger, at); err != nil {
				return fmt.Errorf("replaying added account type: %w", err)
			}
		}

	case *commonpb.LedgerLogPayload_RemovedAccountType:
		if p.RemovedAccountType != nil {
			if types := rawLedgerTypes[ledger]; types != nil {
				delete(types, p.RemovedAccountType.GetName())
				ledgerAccountTypes[ledger] = accounttype.CompileTypes(types)
			}

			if err := w.RemoveAccountType(ledger, p.RemovedAccountType.GetName()); err != nil {
				return fmt.Errorf("replaying removed account type: %w", err)
			}
		}

	case *commonpb.LedgerLogPayload_CreatedTransaction:
		if p.CreatedTransaction == nil || p.CreatedTransaction.GetTransaction() == nil {
			return nil
		}

		tx := p.CreatedTransaction.GetTransaction()
		if err := ephemeralPurgeBuffer.observeVolumes(ledger, tx.GetPostings(), w); err != nil {
			return err
		}
		if err := ApplyPostings(ledger, tx.GetPostings(), w); err != nil {
			return err
		}

		if err := replayEphemeralPurge(ledger, tx.GetPostings(), w, ledgerAccountTypes, ephemeralPurgeBuffer); err != nil {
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
		if err := ephemeralPurgeBuffer.observeVolumes(ledger, revertTx.GetPostings(), w); err != nil {
			return err
		}
		if err := ApplyPostings(ledger, revertTx.GetPostings(), w); err != nil {
			return err
		}

		if err := replayEphemeralPurge(ledger, revertTx.GetPostings(), w, ledgerAccountTypes, ephemeralPurgeBuffer); err != nil {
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
		// ids live on the MirrorFillGap order, which the restore rebuild
		// folds in from AuditItem.serialized_order (applyAuditOrderEffects).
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

type pendingEphemeralPurge struct {
	postings   []*commonpb.Posting
	orderStart int
	ordered    bool
	ordinary   map[string]bool
	presence   map[domain.AccountAssetKey]bool
	modes      map[domain.AccountAssetKey]commonpb.AccountTypePersistence
}

// ExclusionCollector is called once per (ledger, account, asset, color) that
// the replay-time purge logic decides to delete from the replay store. Color
// is part of the volume identity: two color buckets of the same (account,
// asset) can have different purge fates, and collapsing them would let
// EXCLUSION_RECORD_MISMATCH miss a real divergence. The integrity checker
// uses it to derive its exclusion set independently of the
// AppliedProposal.TransientVolumes / LedgerLog.PurgedVolumes records —
// neither is bound to the audit hash chain, so trusting them would let a
// tampered store hide live mutations on otherwise-purged accounts. Other
// replay consumers (backup rebuild) pass nil to discard.
type ExclusionCollector func(ledger, account, asset, color string)

// EphemeralPurgeBuffer accumulates transaction postings until the caller finishes
// comparing pre-purge transaction snapshots. FlushOrder handles EPHEMERAL
// candidates immediately; Flush retains proposal-boundary ordinary semantics.
type EphemeralPurgeBuffer struct {
	byLedger map[string]*pendingEphemeralPurge
	ledgers  []string
}

// NewEphemeralPurgeBuffer creates a buffer for replay callers that know batch
// boundaries, such as the integrity checker via audit entries.
func NewEphemeralPurgeBuffer() *EphemeralPurgeBuffer {
	return &EphemeralPurgeBuffer{
		byLedger: make(map[string]*pendingEphemeralPurge),
	}
}

// Add records postings for a ledger in the current replay batch.
func (b *EphemeralPurgeBuffer) Add(ledger string, postings []*commonpb.Posting) {
	if b == nil || len(postings) == 0 {
		return
	}

	pending := b.pendingLedger(ledger)

	pending.postings = append(pending.postings, postings...)
}

// Flush applies remaining ordinary purge decisions at the proposal boundary.
// collector — when non-nil — is invoked once per purged (ledger, account,
// asset) so the integrity checker can derive its exclusion set from the
// hash-bound audit trail rather than the unhashed proto records.
func (b *EphemeralPurgeBuffer) Flush(
	w Writer,
	ledgerAccountTypes map[string][]accounttype.CompiledType,
	collector ExclusionCollector,
) error {
	if b == nil || len(b.byLedger) == 0 {
		return nil
	}

	for _, ledger := range b.ledgers {
		pending := b.byLedger[ledger]
		var include func(domain.VolumeKey) bool
		if pending.ordered {
			include = func(key domain.VolumeKey) bool { return pending.ordinary[key.Account] }
		}
		for cell, mode := range pending.modes {
			if mode != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || pending.presence[cell] {
				continue
			}
			key := domain.NewVolumeKey(ledger, cell.Account, cell.Asset, cell.Color)
			pair, err := w.GetVolume(key.Bytes())
			if err != nil {
				return err
			}
			if pair == nil {
				continue // A persisted transient cell may already have drained and purged.
			}
			if err := w.DeleteVolume(key.Bytes()); err != nil {
				return err
			}
			if collector != nil {
				collector(ledger, cell.Account, cell.Asset, cell.Color)
			}
		}
		if err := simulateEphemeralPurge(ledger, pending.postings, w, ledgerAccountTypes, collector, include); err != nil {
			return err
		}
	}

	clear(b.byLedger)
	b.ledgers = b.ledgers[:0]

	return nil
}

// observeVolumes captures proposal-base row presence before postings change
// the numeric overlay. A non-persisted TRANSIENT cell may still hold counters
// that a later EPHEMERAL conversion must inherit.
func (b *EphemeralPurgeBuffer) observeVolumes(ledger string, postings []*commonpb.Posting, w Writer) error {
	if b == nil || len(postings) == 0 {
		return nil
	}
	pending := b.pendingLedger(ledger)
	if pending.presence == nil {
		pending.presence = make(map[domain.AccountAssetKey]bool)
	}
	for _, posting := range postings {
		for _, address := range []string{posting.GetSource(), posting.GetDestination()} {
			cell := domain.AccountAssetKey{Account: address, Asset: posting.GetAsset(), Color: posting.GetColor()}
			if _, known := pending.presence[cell]; known {
				continue
			}
			pair, err := w.GetVolume(domain.NewVolumeKey(ledger, address, cell.Asset, cell.Color).Bytes())
			if err != nil {
				return fmt.Errorf("reading replay cell presence: %w", err)
			}
			pending.presence[cell] = pair != nil
		}
	}

	return nil
}

func (b *EphemeralPurgeBuffer) pendingLedger(ledger string) *pendingEphemeralPurge {
	pending := b.byLedger[ledger]
	if pending == nil {
		pending = &pendingEphemeralPurge{}
		b.byLedger[ledger] = pending
		b.ledgers = append(b.ledgers, ledger)
	}

	return pending
}

// CloseAccount forgets physical cells of a closed incarnation, while keeping
// the address's proposal-local candidate selection for a possible rebirth.
func (b *EphemeralPurgeBuffer) CloseAccount(ledger, address string) {
	if pending := b.byLedger[ledger]; pending != nil {
		for cell := range pending.presence {
			if cell.Account == address {
				pending.presence[cell] = false
				delete(pending.modes, cell)
			}
		}
	}
}

// IsEphemeralCandidate freezes an address's selection at its first write in
// this proposal. Current EPHEMERAL fallback patterns and proposed additions
// qualify, even when a NORMAL override currently wins the chart match.
func (b *EphemeralPurgeBuffer) IsEphemeralCandidate(ledger, address string, types, future map[string][]accounttype.CompiledType) bool {
	pending := b.pendingLedger(ledger)
	if pending.ordinary == nil {
		pending.ordinary = make(map[string]bool)
	}
	if ordinary, known := pending.ordinary[address]; known {
		return !ordinary
	}
	tracked := accounttype.FindMatchingType(address, future[ledger]) != nil
	for _, typ := range types[ledger] {
		if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			if _, matches := accounttype.MatchAddress(address, typ.Segments); matches {
				tracked = true
			}
		}
	}
	pending.ordinary[address] = !tracked

	return tracked
}

// FlushOrder consumes the current order's candidate cells without letting a
// later chart-only change reclassify them. Ordinary endpoints remain buffered.
func (b *EphemeralPurgeBuffer) FlushOrder(w Writer, ledgerAccountTypes, candidates map[string][]accounttype.CompiledType, collector ExclusionCollector) error {
	if b == nil {
		return nil
	}
	for _, ledger := range b.ledgers {
		pending := b.byLedger[ledger]
		current := pending.postings[pending.orderStart:]
		if pending.presence == nil {
			pending.presence = make(map[domain.AccountAssetKey]bool)
		}
		if pending.modes == nil {
			pending.modes = make(map[domain.AccountAssetKey]commonpb.AccountTypePersistence)
		}
		cells := make(map[domain.AccountAssetKey]struct{})
		for _, posting := range current {
			for _, address := range []string{posting.GetSource(), posting.GetDestination()} {
				if !b.IsEphemeralCandidate(ledger, address, ledgerAccountTypes, candidates) {
					continue
				}
				cell := domain.AccountAssetKey{Account: address, Asset: posting.GetAsset(), Color: posting.GetColor()}
				mode := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
				if typ := accounttype.FindMatchingType(address, ledgerAccountTypes[ledger]); typ != nil {
					mode = typ.GetPersistence()
				}
				pending.modes[cell] = mode
				cells[cell] = struct{}{}
			}
		}
		include := func(key domain.VolumeKey) bool {
			cell := domain.AccountAssetKey{Account: key.Account, Asset: key.Asset, Color: key.Color}
			_, candidate := cells[cell]

			return candidate && (pending.modes[cell] != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || pending.presence[cell])
		}
		if err := simulateEphemeralPurge(ledger, current, w, ledgerAccountTypes, collector, include); err != nil {
			return err
		}
		for cell := range cells {
			if pending.modes[cell] == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !pending.presence[cell] {
				continue
			}
			pair, err := w.GetVolume(domain.NewVolumeKey(ledger, cell.Account, cell.Asset, cell.Color).Bytes())
			if err != nil {
				return fmt.Errorf("reading finalized replay cell: %w", err)
			}
			pending.presence[cell] = pair != nil
		}
		pending.ordered = true
		pending.orderStart = len(pending.postings)
	}

	return nil
}

func replayEphemeralPurge(
	ledger string,
	postings []*commonpb.Posting,
	w Writer,
	ledgerAccountTypes map[string][]accounttype.CompiledType,
	ephemeralPurgeBuffer *EphemeralPurgeBuffer,
) error {
	if ephemeralPurgeBuffer != nil {
		ephemeralPurgeBuffer.Add(ledger, postings)

		return nil
	}

	// Single-log replay path (no buffer): no exclusion collection — callers
	// that need derived exclusions go through the buffered path which flushes
	// at proposal boundaries.
	return SimulateEphemeralPurge(ledger, postings, w, ledgerAccountTypes, nil)
}

// ProposalBoundaryTracker closes a replayed proposal when an audit success
// range advances the highest log sequence already covered by replay.
type ProposalBoundaryTracker struct {
	lastLogSequence uint64
}

// NewProposalBoundaryTracker creates a tracker seeded with the highest log
// sequence already covered by the replay base, such as a backup checkpoint.
func NewProposalBoundaryTracker(replayedThrough uint64) *ProposalBoundaryTracker {
	return &ProposalBoundaryTracker{lastLogSequence: replayedThrough}
}

// Accept returns true when maxLogSequence represents a new proposal boundary.
func (t *ProposalBoundaryTracker) Accept(maxLogSequence uint64) (uint64, bool) {
	if t == nil || maxLogSequence == 0 || maxLogSequence <= t.lastLogSequence {
		return 0, false
	}

	t.lastLogSequence = maxLogSequence

	return maxLogSequence, true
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

// SimulateEphemeralPurge checks if any account volumes affected by the postings
// have reached zero balance (input == output) on an ephemeral or transient
// account type. If so, it deletes the volume, mirroring the real purge in
// WriteSet.Merge(). When collector is non-nil, every purged
// (ledger, account, asset) tuple is reported to it — the integrity checker
// uses this to build its exclusion set independently of the unhashed
// AppliedProposal / LedgerLog proto records.
func SimulateEphemeralPurge(
	ledger string,
	postings []*commonpb.Posting,
	w Writer,
	ledgerAccountTypes map[string][]accounttype.CompiledType,
	collector ExclusionCollector,
) error {
	return simulateEphemeralPurge(ledger, postings, w, ledgerAccountTypes, collector, nil)
}

func simulateEphemeralPurge(ledger string, postings []*commonpb.Posting, w Writer, ledgerAccountTypes map[string][]accounttype.CompiledType, collector ExclusionCollector, include func(domain.VolumeKey) bool) error {
	compiled := ledgerAccountTypes[ledger]
	if len(compiled) == 0 {
		return nil
	}

	seen := make(map[string]struct{})

	for _, posting := range postings {
		for _, addr := range []string{posting.GetSource(), posting.GetDestination()} {
			if addr == "world" {
				continue
			}

			if _, ok := seen[addr]; ok {
				continue
			}

			seen[addr] = struct{}{}

			matched := accounttype.FindMatchingType(addr, compiled)
			if matched == nil || matched.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL {
				continue
			}

			for _, p := range postings {
				if p.GetSource() != addr && p.GetDestination() != addr {
					continue
				}

				vk := domain.VolumeKey{
					AccountKey: domain.AccountKey{LedgerName: ledger, Account: addr},
					Asset:      p.GetAsset(),
					Color:      p.GetColor(),
				}

				if include != nil && !include(vk) {
					continue
				}
				keyBytes := vk.Bytes()

				pair, err := w.GetVolume(keyBytes)
				if err != nil {
					return fmt.Errorf("reading volume for ephemeral check: %w", err)
				}

				if pair == nil {
					continue
				}

				// Test the cumulative balance the Writer holds.
				inBig := pair.GetInput().ToBigInt()
				outBig := pair.GetOutput().ToBigInt()

				if inBig.Cmp(outBig) == 0 {
					if err := w.DeleteVolume(keyBytes); err != nil {
						return fmt.Errorf("deleting ephemeral volume: %w", err)
					}
					if collector != nil {
						collector(ledger, addr, p.GetAsset(), p.GetColor())
					}
				}
			}
		}
	}

	return nil
}
