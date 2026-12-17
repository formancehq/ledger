package state

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// orderLifecycle holds proposal-local lifecycle effects. No shared cache or
// storage mutation is published until the whole proposal passes validation.
// Keys are indexed by account so closure visits only keys staged in its lifetime.
type orderLifecycle struct {
	perOrder           map[domain.AccountKey]bool
	batchVolumes       []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	volumePersistence  map[domain.VolumeKey]commonpb.AccountTypePersistence
	transientExempt    map[domain.VolumeKey]bool
	charts             map[string]gatedLedgerType
	baseVolumePresent  map[domain.VolumeKey]bool
	persistence        map[domain.AccountKey]commonpb.AccountTypePersistence
	merging            bool
	previous           map[domain.VolumeKey]*raftcmdpb.VolumePair
	volumes            map[domain.AccountKey]map[domain.VolumeKey]struct{}
	metadata           map[domain.AccountKey]map[domain.MetadataKey]struct{}
	purged             map[domain.VolumeKey]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	accounts           map[domain.AccountKey]bool
	accountKeys        []domain.AccountKey
	countDeltas        map[domain.AccountKey]incarnationVolumeDelta
	keys               []domain.VolumeKey
	updates            []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	partition          volumePartitionResult // scratch for the current order
	inputSum           uint256.Int
	outputSum          uint256.Int
	persistedInputSum  uint256.Int
	persistedOutputSum uint256.Int
	logicalDeltas      map[domain.VolumeKey]*volumeDelta
	decreased          []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] // first violation only
	newTransient       map[domain.AccountKey]bool
}

// FinishOrder makes a successful order's lifecycle effects visible to the next
// order through the same declared coverage gate. It runs after skip overlays
// commit, never for rejected, skipped, or idempotently replayed orders.
func (g *gatedScope) FinishOrder(log *commonpb.Log) domain.Describable {
	return g.finishOrder(g, log)
}

func (b *WriteSet) finishOrder(g processing.Scope, log *commonpb.Log) domain.Describable {
	if b.lifecycle == nil {
		if b.gatedLedgerTypes == nil {
			b.gatedLedgerTypes = make(map[string]gatedLedgerType)
		}
		b.lifecycle = &orderLifecycle{
			perOrder:          make(map[domain.AccountKey]bool),
			accounts:          make(map[domain.AccountKey]bool),
			volumePersistence: make(map[domain.VolumeKey]commonpb.AccountTypePersistence),
			transientExempt:   make(map[domain.VolumeKey]bool),
			charts:            make(map[string]gatedLedgerType),
			baseVolumePresent: make(map[domain.VolumeKey]bool),
			persistence:       make(map[domain.AccountKey]commonpb.AccountTypePersistence),
			newTransient:      make(map[domain.AccountKey]bool),
			previous:          make(map[domain.VolumeKey]*raftcmdpb.VolumePair),
			volumes:           make(map[domain.AccountKey]map[domain.VolumeKey]struct{}),
			metadata:          make(map[domain.AccountKey]map[domain.MetadataKey]struct{}),
			purged:            make(map[domain.VolumeKey]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]),
		}
	}
	l := b.lifecycle
	if apply := log.GetPayload().GetApply(); apply != nil {
		data := apply.GetLog().GetData()
		if data.GetAddedAccountType() != nil || data.GetRemovedAccountType() != nil {
			delete(l.charts, apply.GetLedgerName())
			clear(l.persistence)
		}
	}
	clear(l.accounts)
	slot := b.volumes.slot
	keys := l.keys[:0]
	if slot < len(b.volumes.slots) {
		keys = append(keys, b.volumes.slots[slot]...)
	}
	slices.SortFunc(keys, compareVolumeKeys)
	keys = slices.Compact(keys)
	l.keys = keys
	for _, key := range keys {
		l.accounts[key.AccountKey] = false
	}
	if slot < len(b.accountMetadata.slots) {
		for _, key := range b.accountMetadata.slots[slot] {
			_, written := b.Derived.AccountMetadata.DirtyValues()[key]
			l.accounts[key.AccountKey] = l.accounts[key.AccountKey] || written
		}
	}
	// Resolve the chart as it stands at this order, rather than at the end of
	// the proposal. Chart-only orders do not scan or reclassify older accounts.
	clear(b.gatedLedgerTypes)
	for key := range l.accounts {
		if _, ok := b.gatedLedgerTypes[key.LedgerName]; ok {
			continue
		}
		info, err := g.Ledgers().Get(domain.LedgerKey{Name: key.LedgerName})
		if err != nil {
			return domain.StoreFailure("reading lifecycle account types", err)
		}
		entry, cached := l.charts[key.LedgerName]
		if !cached {
			entry = gatedLedgerType{found: true, compiled: accounttype.CompileTypesReader(info.GetAccountTypes())}
			l.charts[key.LedgerName] = entry
		}
		b.gatedLedgerTypes[key.LedgerName] = entry
	}
	for key := range l.accounts {
		if _, cached := l.persistence[key]; cached {
			continue
		}
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, b.gatedLedgerTypes[key.LedgerName].compiled); matched != nil {
			persistence = matched.GetPersistence()
		}
		l.persistence[key] = persistence
	}
	accountKeys := l.accountKeys[:0]
	for key := range l.accounts {
		accountKeys = append(accountKeys, key)
	}
	slices.SortFunc(accountKeys, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	l.accountKeys = accountKeys
	for _, key := range accountKeys {
		if !b.requiresOrderFinalization(key) {
			if err := b.observeBatchAccount(g, key, log.GetSequence()); err != nil {
				return err
			}
			delete(l.accounts, key)
		}
	}
	clear(l.updates)
	updates := l.updates[:0]
	for _, key := range keys {
		if err := g.CheckCoverage(dal.SubAttrVolume, key); err != nil {
			return domain.StoreFailure("checking lifecycle volume coverage", err)
		}
		if err := g.CheckCoverage(dal.SubAttrAccountIncarnation, key.AccountKey); err != nil {
			return domain.StoreFailure("checking lifecycle owner coverage", err)
		}
		if !l.perOrder[key.AccountKey] {
			if b.fsm.sentinelMode {
				if err := b.observeBatchMonotonicity(key); err != nil {
					return err
				}
			}

			continue
		}
		old, known := l.previous[key]
		if !known {
			var err error
			old, err = b.Derived.Volumes.GetBase(key)
			if err != nil && !errors.Is(err, domain.ErrNotFound) {
				return domain.StoreFailure("reading lifecycle base volume", err)
			}
			l.baseVolumePresent[key] = old != nil
		}
		value, err := b.Derived.Volumes.Get(key)
		if err != nil {
			return domain.StoreFailure("reading lifecycle volume", err)
		}
		update := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: key, CanonicalKey: key.Bytes(), New: value}
		if old != nil {
			update.Old = kv.Some(old)
		}
		updates = append(updates, update)
		if l.volumes[key.AccountKey] == nil {
			l.volumes[key.AccountKey] = make(map[domain.VolumeKey]struct{})
		}
		l.volumes[key.AccountKey][key] = struct{}{}
	}
	if slot < len(b.accountMetadata.slots) {
		for _, key := range b.accountMetadata.slots[slot] {
			if !l.perOrder[key.AccountKey] {
				continue
			}
			if l.metadata[key.AccountKey] == nil {
				l.metadata[key.AccountKey] = make(map[domain.MetadataKey]struct{})
			}
			l.metadata[key.AccountKey][key] = struct{}{}
		}
	}
	if len(l.accounts) == 0 {
		return nil
	}
	if err := b.ensureTouchedAccountIncarnations(g, log.GetSequence(), l.accounts); err != nil {
		return err
	}
	for i := range updates {
		key := updates[i].Key
		mode := l.persistence[key.AccountKey]
		if mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && l.volumePersistence[key] != mode {
			l.transientExempt[key] = l.baseVolumePresent[key] && updates[i].Old.IsDefined() && !isVolumeZeroBalance(updates[i].Old.Value())
		}
		l.volumePersistence[key] = mode
		identity, _, err := b.Derived.accountCacheIdentity(updates[i].Key.AccountKey, updates[i].CanonicalKey)
		if err != nil {
			return domain.StoreFailure("resolving lifecycle cache identity", err)
		}
		updates[i].ID, updates[i].Tag = identity.ID, identity.Tag
	}
	part, err := b.partitionVolumes(updates)
	if err != nil {
		return domain.StoreFailure("partitioning lifecycle volumes", err)
	}
	closedBefore := len(b.closedAccounts)
	if err := b.adjustIncarnationVolumeCounts(part); err != nil {
		return domain.StoreFailure("updating lifecycle counts", err)
	}
	l.updates = updates
	l.partition = part
	accumulateVolumeSums(&l.inputSum, &l.outputSum, updates)
	if b.fsm.sentinelMode {
		accumulateVolumeSums(&l.persistedInputSum, &l.persistedOutputSum, part.kept)
		accumulateVolumeSums(&l.persistedInputSum, &l.persistedOutputSum, part.purged)
		if l.logicalDeltas == nil {
			l.logicalDeltas = make(map[domain.VolumeKey]*volumeDelta)
		}
		accumulateVolumeDeltas(l.logicalDeltas, updates)
		if len(l.decreased) == 0 {
			for _, u := range updates {
				if volumeUpdateDecreased(u) {
					l.decreased = append(l.decreased, u)

					break
				}
			}
		}
	}
	for _, u := range updates {
		l.previous[u.Key] = u.New
		delete(l.purged, u.Key)
	}
	for _, u := range part.kept {
		l.baseVolumePresent[u.Key] = true
	}
	for _, u := range part.purged {
		b.Derived.Volumes.Delete(u.Key)
		l.previous[u.Key] = nil
		l.baseVolumePresent[u.Key] = false
		l.transientExempt[u.Key] = false
		l.purged[u.Key] = u
	}
	for _, closed := range b.closedAccounts[closedBefore:] {
		for key := range l.volumes[closed.AccountKey] {
			delete(b.Derived.Volumes.DirtyValues(), key)
			delete(b.Derived.Volumes.DirtyDeletions(), key)
			l.previous[key] = nil
			l.baseVolumePresent[key] = false
			l.transientExempt[key] = false
		}
		for key := range l.metadata[closed.AccountKey] {
			delete(b.Derived.AccountMetadata.DirtyValues(), key)
			delete(b.Derived.AccountMetadata.DirtyDeletions(), key)
		}
		delete(l.volumes, closed.AccountKey)
		delete(l.metadata, closed.AccountKey)
	}
	for key := range l.accounts {
		if !l.newTransient[key] {
			continue
		}
		row, ok := b.Derived.AccountIncarnations.DirtyValues()[key]
		if !ok || row.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || row.GetInsertedAt() != nil {
			continue
		}
		hasMetadata := false
		for metadataKey := range l.metadata[key] {
			if _, ok := b.Derived.AccountMetadata.DirtyValues()[metadataKey]; ok {
				hasMetadata = true

				break
			}
		}
		if !hasMetadata {
			delete(b.Derived.AccountIncarnations.DirtyValues(), key)
		}
	}
	if apply := log.GetPayload().GetApply(); apply != nil {
		ledgerLog := apply.GetLog()
		// The order's updates are already sorted and deduplicated. Preserve
		// that order directly rather than rebuilding intersection maps.
		for _, u := range part.purged {
			v := &commonpb.TouchedVolume{Account: u.Key.Account, Asset: u.Key.Asset, Color: u.Key.Color}
			if isNewVolumeUpdate(u) {
				ledgerLog.EphemeralVolumes = append(ledgerLog.EphemeralVolumes, v)
			} else {
				ledgerLog.PurgedVolumes = append(ledgerLog.PurgedVolumes, v)
			}
		}
		for _, u := range part.kept {
			if isNewVolumeUpdate(u) {
				ledgerLog.NewKeptVolumes = append(ledgerLog.NewKeptVolumes, &commonpb.TouchedVolume{Account: u.Key.Account, Asset: u.Key.Asset, Color: u.Key.Color})
			}
		}
		for _, closed := range b.closedAccounts[closedBefore:] {
			ledgerLog.PurgedAccounts = append(ledgerLog.PurgedAccounts, closed.Account)
		}
	}

	return nil
}

// checkLifecycleVolumes runs at Merge, preserving fatal merge-failure semantics.
// Conservation totals include every order, even lifetimes closed and reopened
// within this proposal. Sentinel deltas use arbitrary precision across births.
func (b *WriteSet) checkLifecycleVolumes() error {
	l := b.lifecycle
	if !l.inputSum.Eq(&l.outputSum) {
		err := &ErrDoubleEntryInvariantViolated{InputSum: l.inputSum.Dec(), OutputSum: l.outputSum.Dec()}
		assert.Unreachable("all volume updates conserve double entry", map[string]any{"error": err.Error()})

		return err
	}
	if b.fsm.sentinelMode {
		if !l.persistedInputSum.Eq(&l.persistedOutputSum) {
			err := &ErrDoubleEntryInvariantViolated{InputSum: l.persistedInputSum.Dec(), OutputSum: l.persistedOutputSum.Dec()}
			assert.Unreachable("persisted volume updates conserve double entry", map[string]any{"error": err.Error()})

			return fmt.Errorf("persisted double-entry invariant violated (transient excluded): %w", err)
		}

		return verifyVolumeUpdateMonotonicity(l.decreased)
	}

	return nil
}
