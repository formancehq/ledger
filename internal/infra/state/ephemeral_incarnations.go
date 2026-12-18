package state

import (
	"cmp"
	"errors"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Only addresses that can be EPHEMERAL in this proposal enter this overlay.
// Ordinary NORMAL and TRANSIENT accounts retain proposal-boundary finalization.
// The journals retain the accounting effects of closed incarnations, whose
// current-state rows are absent from the final write set.
type ephemeralIncarnations struct {
	accounts           map[domain.AccountKey]*ephemeralAccount
	writes             map[domain.VolumeKey]ephemeralVolumeWrite
	purged             map[domain.VolumeKey]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	logical, persisted []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
}

type ephemeralAccount struct {
	volumes  map[domain.VolumeKey]ephemeralVolume
	metadata map[domain.MetadataKey]struct{}
	created  bool
}

type ephemeralVolume struct {
	value                      *raftcmdpb.VolumePair
	persistence                commonpb.AccountTypePersistence
	persisted, transientExempt bool
}

// ephemeralVolumeWrite captures the order's first prior state and latest value.
// Intermediate zero balances never trigger closure.
type ephemeralVolumeWrite struct {
	before ephemeralVolume
	value  *raftcmdpb.VolumePair
}

// volumeWriter gives the business write path an error-returning operation for
// coverage-checked capture, without adding reads to generic Accessor.Put.
type volumeWriter struct {
	processing.Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]

	scope processing.Scope
	batch *WriteSet
}

func (w *volumeWriter) PutVolume(key domain.VolumeKey, value *raftcmdpb.VolumePair) error {
	b := w.batch
	if b.ephemeral != nil {
		if write, captured := b.ephemeral.writes[key]; captured {
			write.value = value
			b.ephemeral.writes[key] = write
			w.Put(key, value)

			return nil
		}
	}
	chart, err := b.volumeWriteChart(w.scope, key.LedgerName)
	if err != nil {
		return err
	}
	candidate, classified := b.volumeCandidates[key.AccountKey]
	if !classified && (len(chart) > 0 || len(b.futureEphemeralTypes[key.LedgerName]) > 0 || b.tracksEphemeral(key.AccountKey)) {
		candidate = b.tracksEphemeral(key.AccountKey) || accounttype.FindMatchingType(key.Account, b.futureEphemeralTypes[key.LedgerName]) != nil
		for _, typ := range chart {
			if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
				if _, matches := accounttype.MatchAddress(key.Account, typ.Segments); matches {
					candidate = true

					break
				}
			}
		}
		if b.volumeCandidates == nil {
			b.volumeCandidates = make(map[domain.AccountKey]bool)
		}
		b.volumeCandidates[key.AccountKey] = candidate
	}
	if candidate {
		// Read before replacing the value, under this order's volume and owner
		// coverage. Retain the first prior state across repeated writes.
		previous, err := w.Get(key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return err
		}
		if b.ephemeral == nil {
			b.ephemeral = &ephemeralIncarnations{accounts: make(map[domain.AccountKey]*ephemeralAccount), purged: make(map[domain.VolumeKey]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair])}
		}
		if b.ephemeral.writes == nil {
			b.ephemeral.writes = make(map[domain.VolumeKey]ephemeralVolumeWrite)
		}
		write, known := b.ephemeral.writes[key]
		if !known {
			if account := b.ephemeral.accounts[key.AccountKey]; account != nil {
				write.before, known = account.volumes[key]
			}
			if !known && previous != nil {
				write.before.value = previous.Mutate()
				write.before.persisted = true
			}
		}
		write.value = value
		b.ephemeral.writes[key] = write
	}
	w.Put(key, value)

	return nil
}

// One business order writes a single ledger. Cache its chart without allocating
// a map for ordinary NORMAL/TRANSIENT orders. BeginOrder invalidates this view.
func (b *WriteSet) volumeWriteChart(scope processing.Scope, ledger string) ([]accounttype.CompiledType, error) {
	if b.volumeChartLedger == ledger {
		return b.volumeChart, nil
	}
	info, err := scope.Ledgers().Get(domain.LedgerKey{Name: ledger})
	if err != nil {
		return nil, err
	}
	hasEphemeral := false
	info.GetAccountTypes().Range(func(_ string, typ commonpb.AccountTypeReader) bool {
		hasEphemeral = typ.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL

		return !hasEphemeral
	})
	b.volumeChartLedger = ledger
	b.volumeChart = nil
	if hasEphemeral {
		b.volumeChart = accounttype.CompileTypesReader(info.GetAccountTypes())
	}

	return b.volumeChart, nil
}

// Include future EPHEMERAL patterns so earlier NORMAL writes to a conversion
// candidate are counted under their own coverage. A metadata-only conversion
// must not reread those earlier volume keys through its narrower scope.
func (b *WriteSet) prepareAccountTypes(orders []*raftcmdpb.Order) {
	add := func(ledger string, typ *commonpb.AccountType) {
		if typ.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			return
		}
		if b.futureEphemeralTypes == nil {
			b.futureEphemeralTypes = make(map[string][]accounttype.CompiledType)
		}
		b.futureEphemeralTypes[ledger] = append(b.futureEphemeralTypes[ledger], accounttype.CompileTypes(map[string]*commonpb.AccountType{typ.GetName(): typ})...)
	}
	for _, order := range orders {
		ls := order.GetLedgerScoped()
		for _, typ := range ls.GetCreateLedger().GetAccountTypes() {
			add(ls.GetLedger(), typ)
		}
		add(ls.GetLedger(), ls.GetApply().GetAddAccountType().GetAccountType())
	}
}

func (b *WriteSet) tracksEphemeral(key domain.AccountKey) bool {
	return b.ephemeral != nil && b.ephemeral.accounts[key] != nil
}

func (g *gatedScope) FinishOrder(log *commonpb.Log) domain.Describable {
	return g.finishEphemeralIncarnations(g, log)
}

func (b *WriteSet) finishEphemeralIncarnations(scope processing.Scope, log *commonpb.Log) domain.Describable {
	slot := b.volumes.slot
	if (slot >= len(b.volumes.slots) || len(b.volumes.slots[slot]) == 0) && (slot >= len(b.accountMetadata.slots) || len(b.accountMetadata.slots[slot]) == 0) {
		return nil
	}
	// The common NORMAL/TRANSIENT-only proposal needs no incarnation overlay,
	// candidate maps, volume partitions or per-order owner updates.
	if apply := log.GetPayload().GetApply(); apply != nil && apply.GetLedgerName() != "" && b.ephemeral == nil && len(b.futureEphemeralTypes[apply.GetLedgerName()]) == 0 {
		info, err := scope.Ledgers().Get(domain.LedgerKey{Name: apply.GetLedgerName()})
		if err != nil {
			return domain.StoreFailure("reading ephemeral account types", err)
		}
		hasEphemeral := false
		info.GetAccountTypes().Range(func(_ string, typ commonpb.AccountTypeReader) bool {
			hasEphemeral = typ.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL

			return !hasEphemeral
		})
		if !hasEphemeral {
			return nil
		}
	}
	touched := make(map[domain.AccountKey]bool)
	var keys []domain.VolumeKey
	if slot < len(b.volumes.slots) {
		keys = append(keys, b.volumes.slots[slot]...)
	}
	for _, key := range keys {
		touched[key.AccountKey] = false
	}
	if slot < len(b.accountMetadata.slots) {
		for _, key := range b.accountMetadata.slots[slot] {
			_, written := b.Derived.AccountMetadata.DirtyValues()[key]
			touched[key.AccountKey] = touched[key.AccountKey] || written
		}
	}
	charts := make(map[string][]accounttype.CompiledType)
	accounts := make([]domain.AccountKey, 0, len(touched))
	for key := range touched {
		accounts = append(accounts, key)
	}
	slices.SortFunc(accounts, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	for _, key := range accounts {
		chart, known := charts[key.LedgerName]
		if !known {
			info, err := scope.Ledgers().Get(domain.LedgerKey{Name: key.LedgerName})
			if err != nil {
				return domain.StoreFailure("reading ephemeral account types", err)
			}
			chart = accounttype.CompileTypesReader(info.GetAccountTypes())
			charts[key.LedgerName] = chart
		}
		candidate := b.tracksEphemeral(key) || accounttype.FindMatchingType(key.Account, b.futureEphemeralTypes[key.LedgerName]) != nil
		for _, typ := range chart {
			if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
				if _, matches := accounttype.MatchAddress(key.Account, typ.Segments); matches {
					candidate = true

					break
				}
			}
		}
		if !candidate {
			continue
		}
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
			return domain.StoreFailure("checking ephemeral owner coverage", err)
		}
		if b.ephemeral == nil {
			b.ephemeral = &ephemeralIncarnations{accounts: make(map[domain.AccountKey]*ephemeralAccount), purged: make(map[domain.VolumeKey]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair])}
		}
		account := b.ephemeral.accounts[key]
		if account == nil {
			account = &ephemeralAccount{volumes: make(map[domain.VolumeKey]ephemeralVolume), metadata: make(map[domain.MetadataKey]struct{})}
			b.ephemeral.accounts[key] = account
		}
		mode := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, chart); matched != nil {
			mode = matched.GetPersistence()
		}
		first := b.firstUsages[key]
		if first == nil {
			first = b.Date
		}
		_, ownerErr := b.Derived.AccountIncarnations.Get(key)
		if ownerErr != nil && !errors.Is(ownerErr, domain.ErrNotFound) {
			return domain.StoreFailure("reading ephemeral owner", ownerErr)
		}
		if err := b.ensureAccountIncarnation(scope, key, mode, log.GetSequence(), touched[key], first, b.Date); err != nil {
			return err
		}
		account.created = account.created || errors.Is(ownerErr, domain.ErrNotFound)
		part := volumePartitionResult{}
		var updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
		slices.SortFunc(keys, compareVolumeKeys)
		keys = slices.Compact(keys)
		for _, volume := range keys {
			if volume.AccountKey != key {
				continue
			}
			if err := scope.CheckCoverage(dal.SubAttrVolume, volume); err != nil {
				return domain.StoreFailure("checking ephemeral volume coverage", err)
			}
			write, captured := b.ephemeral.writes[volume]
			before, known := account.volumes[volume]
			if captured {
				before, known = write.before, true
			}
			if !known {
				old, err := b.Derived.Volumes.GetBase(volume)
				if err != nil && !errors.Is(err, domain.ErrNotFound) {
					return domain.StoreFailure("reading ephemeral base volume", err)
				}
				before.value, before.persisted = old, old != nil
			}
			value := write.value
			if !captured {
				// Raw engine writes (recovery and replay fixtures) do not use
				// the covered business writer. Reduce them under this scope.
				var err error
				value, err = b.Derived.Volumes.Get(volume)
				if err != nil {
					return domain.StoreFailure("reading ephemeral volume", err)
				}
			}
			update := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: volume, CanonicalKey: volume.Bytes(), New: value}
			if before.value != nil {
				update.Old = kv.Some(before.value)
			}
			identity, _, err := b.Derived.accountCacheIdentity(key, update.CanonicalKey)
			if err != nil {
				return domain.StoreFailure("resolving ephemeral cache identity", err)
			}
			update.ID, update.Tag = identity.ID, identity.Tag
			// Logical counters can include earlier TRANSIENT activity without
			// an existing persisted cell. Counts/annotations use row presence.
			logical := update
			if !before.persisted {
				update.Old = kv.None[*raftcmdpb.VolumePair]()
			}
			after := ephemeralVolume{value: value, persistence: mode, persisted: true, transientExempt: before.transientExempt}
			if mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && before.persistence != mode {
				after.transientExempt = before.persisted && before.value != nil && !isVolumeZeroBalance(before.value)
			}
			switch {
			case mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !before.persisted:
				part.transient = append(part.transient, update)
				after.persisted = false
			case mode != commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL && isVolumeZeroBalance(value):
				part.purged = append(part.purged, update)
				after.value, after.persisted, after.transientExempt = nil, false, false
				b.Derived.Volumes.Delete(volume)
			default:
				part.kept = append(part.kept, update)
			}
			delete(b.ephemeral.purged, volume)
			account.volumes[volume] = after
			updates = append(updates, logical)
		}
		if slot < len(b.accountMetadata.slots) {
			for _, metadata := range b.accountMetadata.slots[slot] {
				if metadata.AccountKey == key {
					account.metadata[metadata] = struct{}{}
				}
			}
		}
		deltas := make(map[domain.AccountKey]incarnationVolumeDelta)
		accumulateIncarnationVolumeDeltas(deltas, part)
		closedBefore := len(b.closedAccounts)
		if err := b.adjustAccountIncarnationCounts(key, deltas[key]); err != nil {
			return domain.StoreFailure("updating ephemeral live cells", err)
		}
		b.ephemeral.logical = append(b.ephemeral.logical, updates...)
		b.ephemeral.persisted = append(b.ephemeral.persisted, part.kept...)
		b.ephemeral.persisted = append(b.ephemeral.persisted, part.purged...)
		for _, update := range part.purged {
			b.ephemeral.purged[update.Key] = update
		}
		if len(b.closedAccounts) != closedBefore {
			for volume, cell := range account.volumes {
				delete(b.Derived.Volumes.DirtyValues(), volume)
				delete(b.Derived.Volumes.DirtyDeletions(), volume)
				cell.value, cell.persisted, cell.transientExempt = nil, false, false
				account.volumes[volume] = cell
			}
			for metadata := range account.metadata {
				delete(b.Derived.AccountMetadata.DirtyValues(), metadata)
				delete(b.Derived.AccountMetadata.DirtyDeletions(), metadata)
			}
			clear(account.metadata)
			delete(b.firstUsages, key)
		}
		if row, ok := b.Derived.AccountIncarnations.DirtyValues()[key]; ok && account.created && row.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && row.GetInsertedAt() == nil {
			hasMetadata := false
			for metadata := range account.metadata {
				if _, ok := b.Derived.AccountMetadata.DirtyValues()[metadata]; ok {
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
			for _, update := range part.purged {
				v := &commonpb.TouchedVolume{Account: update.Key.Account, Asset: update.Key.Asset, Color: update.Key.Color}
				if isNewVolumeUpdate(update) {
					ledgerLog.EphemeralVolumes = append(ledgerLog.EphemeralVolumes, v)
				} else {
					ledgerLog.PurgedVolumes = append(ledgerLog.PurgedVolumes, v)
				}
			}
			for _, update := range part.kept {
				if isNewVolumeUpdate(update) {
					ledgerLog.NewKeptVolumes = append(ledgerLog.NewKeptVolumes, &commonpb.TouchedVolume{Account: update.Key.Account, Asset: update.Key.Asset, Color: update.Key.Color})
				}
			}
			if len(b.closedAccounts) != closedBefore {
				ledgerLog.PurgedAccounts = append(ledgerLog.PurgedAccounts, key.Account)
			}
		}
	}

	return nil
}

func (b *WriteSet) ordinaryPartition(part volumePartitionResult) volumePartitionResult {
	if b.ephemeral == nil {
		return part
	}
	filter := func(updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
		var ordinary []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
		for _, update := range updates {
			if !b.tracksEphemeral(update.Key.AccountKey) {
				ordinary = append(ordinary, update)
			}
		}

		return ordinary
	}

	return volumePartitionResult{kept: filter(part.kept), purged: filter(part.purged), transient: filter(part.transient)}
}

func (b *WriteSet) logicalVolumeUpdates(final []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
	if b.ephemeral == nil {
		return final
	}
	var logical []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	for _, update := range final {
		if !b.tracksEphemeral(update.Key.AccountKey) {
			logical = append(logical, update)
		}
	}

	return append(logical, b.ephemeral.logical...)
}

func (b *WriteSet) verifyPostingDeltas(logs []*commonpb.Log) error {
	return verifyVolumeDeltasMatchPostings(b.allVolumeUpdates, logs)
}
