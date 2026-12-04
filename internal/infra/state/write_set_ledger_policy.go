package state

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
)

func (b *WriteSet) flushLedgerAttributes(batch *dal.WriteSession, genByte byte, d mergeDrained) error {
	if !b.fsm.State.fragmentedStorage {
		return flushAttributeAndCache(b.attrs.Ledger, batch, genByte, dal.SubAttrLedger,
			d.ledgerUpdates, d.ledgerDeletions, &b.bloomUpdates.Ledgers, "ledgers", !b.auditReplay)
	}

	for _, update := range d.ledgerUpdates {
		name := string(update.CanonicalKey)
		if err := saveLedgerManifest(batch, policyrecord.Canonical, name, update.New); err != nil {
			return fmt.Errorf("saving ledger attribute manifest for %q: %w", name, err)
		}
		// Generation recovery expects the full logical value. The primary
		// owner manifest is never written to the generation snapshot.
		raw, err := batch.MarshalProto(update.New)
		if err != nil {
			return fmt.Errorf("encoding ledger cache value for %q: %w", name, err)
		}
		if err := writeCacheRaw(batch, genByte, dal.SubAttrLedger, update.ID, update.Tag, false, raw); err != nil {
			return fmt.Errorf("writing ledger cache value for %q: %w", name, err)
		}
		b.bloomUpdates.Ledgers = append(b.bloomUpdates.Ledgers, update.ID)
	}

	for _, deletion := range d.ledgerDeletions {
		if err := b.attrs.Ledger.Delete(batch, deletion.CanonicalKey); err != nil {
			return fmt.Errorf("deleting ledger attribute: %w", err)
		}
		if err := writeCacheTombstone(batch, genByte, dal.SubAttrLedger, deletion.ID, deletion.Tag); err != nil {
			return fmt.Errorf("writing ledger cache tombstone: %w", err)
		}
	}

	return nil
}

func (b *WriteSet) flushLedgerPolicyFields(batch *dal.WriteSession, d mergeDrained, createdLogs []*commonpb.Log) error {
	// Only a successful CreateLedger proves there was no ledger policy before
	// the proposal. A missing cache entry alone cannot establish that fact.
	var created map[string]struct{}
	for _, log := range createdLogs {
		if ledger := log.GetPayload().GetCreateLedger(); ledger != nil {
			if created == nil {
				created = make(map[string]struct{})
			}
			created[ledger.GetName()] = struct{}{}
		}
	}
	for _, projection := range [...]policyrecord.Projection{policyrecord.Canonical, policyrecord.Global} {
		for _, update := range d.ledgerUpdates {
			name := string(update.CanonicalKey)
			stage := policyrecord.StageFields
			if _, ok := created[name]; ok {
				stage = policyrecord.StageNewFields
			}
			if err := stage(batch, projection, name, update.New); err != nil {
				return fmt.Errorf("staging ledger policy fields for projection %d, ledger %q: %w", projection, name, err)
			}
		}
	}
	for _, deletion := range d.ledgerDeletions {
		if err := policyrecord.DeleteFields(batch, policyrecord.Canonical, string(deletion.CanonicalKey)); err != nil {
			return fmt.Errorf("deleting canonical ledger policy fields: %w", err)
		}
	}

	return nil
}

func (b *WriteSet) saveLedgerInfo(batch *dal.WriteSession, name string, info *commonpb.LedgerInfo) error {
	if !b.fsm.State.fragmentedStorage {
		return SaveLedger(batch, name, info)
	}

	return saveLedgerManifest(batch, policyrecord.Global, name, info)
}

func saveLedgerManifest(batch *dal.WriteSession, projection policyrecord.Projection, name string, info *commonpb.LedgerInfo) error {
	key, err := policyrecord.OwnerKey(projection, name)
	if err != nil {
		return err
	}
	raw, err := policyrecord.EncodeManifest(info)
	if err != nil {
		return err
	}

	return batch.SetBytes(key, raw)
}
