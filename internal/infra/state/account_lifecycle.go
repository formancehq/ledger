package state

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// accountLifecycle owns account persistence policy and per-order lifetime transitions.
// It stages changes in the proposal overlay; only WriteSet publishes shared cache
// changes and writes storage. It has no Machine or storage-read capability.
type accountLifecycle struct {
	derived *DerivedRegistry
	// gatedLedgerTypes holds the account types ValidateTransientVolumes
	// resolved through the gated Scope, keyed by ledger name. partitionVolumes
	// consumes it at Merge time so volume classification is driven by
	// proposal-declared, coverage-gated data instead of a raw parent-cache
	// read (invariant #9).
	//
	// Both consumers walk the same key set: DirtyValues() returns the very map
	// Derived.Volumes.Merge() drains into volumeUpdates, and the only four
	// volume writers (processor_posting.go, processor_transaction_numscript.go)
	// live on the order path, which always runs ValidateTransientVolumes first
	// (machine.go:1539 before machine.go:1568). A technical-only proposal has
	// no orders, hence no volume updates, so the absence of an entry at Merge
	// time is impossible by design rather than an expected miss.
	gatedLedgerTypes     map[string]gatedLedgerType
	closedAccounts       []accountClosure
	ephemeral            *ephemeralIncarnations
	futureEphemeralTypes map[string][]accounttype.CompiledType

	// firstUsages holds, per account written by this proposal's logs, the
	// earliest effective date of those writes (domain.VisitAccountWrites).
	firstUsages map[domain.AccountKey]*commonpb.Timestamp

	// purgedByLog[i] is the deduplicated list of (account, asset) volumes
	// drained to zero (had a prior non-zero balance, now zero and evicted
	// from Pebble) by the log produced by order i. DISJOINT from
	// newKeptByLog and ephemeralByLog. Injected into each
	// LedgerLog.purged_volumes before AppendLogs.
	purgedByLog [][]*commonpb.TouchedVolume

	// newKeptByLog[i] is the deduplicated list of (account, asset) volumes
	// whose persistent entry was newly created by order i AND survived
	// past commit. DISJOINT from purgedByLog and ephemeralByLog. Injected
	// into each LedgerLog.new_kept_volumes before AppendLogs. Feeds the
	// usagebuilder's VolumeCount projection.
	newKeptByLog [][]*commonpb.TouchedVolume

	// ephemeralByLog[i] is the deduplicated list of (account, asset)
	// volumes that were both newly created AND purged by order i — pure
	// ephemeral. DISJOINT from purgedByLog and newKeptByLog. Injected
	// into each LedgerLog.ephemeral_volumes before AppendLogs. Consumed
	// by the index builder (skip acct->tx mappings) alongside
	// purgedByLog; contributes 0 to VolumeCount.
	ephemeralByLog [][]*commonpb.TouchedVolume
}

// accountVolumeEffects separates accounting history from the final stored rows.
// The commit engine consumes these resolved sets without reclassifying accounts.
type accountVolumeEffects struct {
	accountDeletions   []domain.AccountKey
	final, annotations volumePartitionResult
	logical, persisted []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	cacheUpdates       []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
}

// absorbFirstUsages records the earliest effective date of each account write
// in an applied ledger log.
func (b *accountLifecycle) absorbFirstUsages(apply *commonpb.ApplyLedgerLog, date *commonpb.Timestamp) {
	ledger := apply.GetLedgerName()
	domain.VisitAccountWrites(apply.GetLog().GetData(), date, func(account string, at *commonpb.Timestamp) {
		if at == nil {
			assert.Unreachable("account write has an effective date", map[string]any{"ledger": ledger, "account": account})

			return
		}
		if b.firstUsages == nil {
			b.firstUsages = make(map[domain.AccountKey]*commonpb.Timestamp)
		}
		key := domain.AccountKey{LedgerName: ledger, Account: account}
		if current := b.firstUsages[key]; current == nil || at.GetData() < current.GetData() {
			b.firstUsages[key] = at
		}
	})
}

// accountClosure identifies an account closed by a successful order.
type accountClosure struct {
	domain.AccountKey
}

// ensureAccountIncarnations observes the final account write set for this
// proposal. It opens an incarnation for each touched normal or ephemeral
// account, and updates any existing incarnation when its account is touched.
// Transient metadata has a durable owner for cache provenance. Its owner
// has no account dates until a non-transient write opens the account.
func (b *accountLifecycle) ensureAccountIncarnations(scope processing.Scope, birthSequence uint64) domain.Describable {
	seen := make(map[domain.AccountKey]bool) // whether this proposal writes account metadata
	for volume := range b.derived.Volumes.DirtyValues() {
		seen[volume.AccountKey] = false
	}
	for volume := range b.derived.Volumes.DirtyDeletions() {
		seen[volume.AccountKey] = false
	}
	for metadata := range b.derived.AccountMetadata.DirtyValues() {
		seen[metadata.AccountKey] = true
	}
	for metadata := range b.derived.AccountMetadata.DirtyDeletions() {
		if _, touched := seen[metadata.AccountKey]; !touched {
			seen[metadata.AccountKey] = false
		}
	}

	accounts := make([]domain.AccountKey, 0, len(seen))
	for key := range seen {
		if !b.tracksEphemeral(key) {
			accounts = append(accounts, key)
		}
	}
	slices.SortFunc(accounts, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	if len(accounts) == 0 {
		return nil
	}
	date := scope.GetDate().Mutate()

	for _, key := range accounts {
		ledgerType, ok := b.gatedLedgerTypes[key.LedgerName]
		if !ok {
			info, err := scope.Ledgers().Get(domain.LedgerKey{Name: key.LedgerName})
			if errors.Is(err, domain.ErrNotFound) {
				b.gatedLedgerTypes[key.LedgerName] = gatedLedgerType{}

				continue
			}
			if err != nil {
				return domain.StoreFailure("loading ledger for account incarnation", err)
			}
			ledgerType = gatedLedgerType{
				compiled: accounttype.CompileTypesReader(info.GetAccountTypes()),
				found:    true,
			}
			b.gatedLedgerTypes[key.LedgerName] = ledgerType
		}
		if !ledgerType.found {
			continue
		}
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, ledgerType.compiled); matched != nil {
			persistence = matched.GetPersistence()
		}
		firstUsage := b.firstUsages[key]
		if firstUsage == nil {
			firstUsage = date
		}
		if err := b.ensureAccountIncarnation(scope, key, persistence, birthSequence, seen[key], firstUsage, date); err != nil {
			return err
		}
	}

	return nil
}

// ensureAccountIncarnation initializes or updates the current owner. Ordinary
// accounts use the proposal boundary; ephemeral candidates use their order.
func (b *accountLifecycle) ensureAccountIncarnation(scope processing.Scope, key domain.AccountKey, persistence commonpb.AccountTypePersistence, birthSequence uint64, writesMetadata bool, firstUsage, date *commonpb.Timestamp) domain.Describable {
	if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
		return domain.StoreFailure("checking account incarnation coverage", err)
	}
	if incarnation, err := b.derived.AccountIncarnations.Get(key); err == nil {
		hasDates := incarnation.GetInsertedAt() != nil || persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
		lowersFirstUsage := hasDates && (incarnation.GetFirstUsage() == nil || firstUsage.GetData() < incarnation.GetFirstUsage().GetData())
		if incarnation.GetPersistence() != persistence || hasDates && (incarnation.GetInsertedAt() == nil || incarnation.GetUpdatedAt().GetData() != date.GetData()) || lowersFirstUsage {
			updated := incarnation.CloneVT()
			updated.Persistence = persistence
			if hasDates {
				if updated.GetInsertedAt() == nil {
					updated.InsertedAt = date.CloneVT()
				}
				updated.UpdatedAt = date.CloneVT()
			}
			if lowersFirstUsage {
				updated.FirstUsage = firstUsage.CloneVT()
			}
			b.derived.AccountIncarnations.Put(key, updated)
		}

		return nil
	} else if !errors.Is(err, domain.ErrNotFound) {
		return domain.StoreFailure("reading account incarnation", err)
	}
	if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !writesMetadata {
		return nil
	}
	if birthSequence == 0 {
		return domain.StoreFailure("opening account incarnation", errors.New("invariant: account mutation has no log sequence"))
	}
	incarnation := &commonpb.AccountIncarnation{Persistence: persistence, BirthSequence: birthSequence}
	if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
		incarnation.InsertedAt = date.CloneVT()
		incarnation.UpdatedAt = date.CloneVT()
		incarnation.FirstUsage = firstUsage.CloneVT()
	}
	b.derived.AccountIncarnations.Put(key, incarnation)

	return nil
}

type incarnationVolumeDelta struct{ rows, live int64 }

// adjustIncarnationVolumeCounts applies an order's persisted-volume partition.
// The count tracks all (asset, color) cells, so closing one asset cannot close
// an ephemeral account that still owns another.
func (b *accountLifecycle) adjustIncarnationVolumeCounts(part volumePartitionResult) error {
	deltas := make(map[domain.AccountKey]incarnationVolumeDelta)
	accumulateIncarnationVolumeDeltas(deltas, part)
	for key := range b.derived.AccountIncarnations.DirtyValues() {
		if !b.tracksEphemeral(key) {
			if _, ok := deltas[key]; !ok {
				deltas[key] = incarnationVolumeDelta{}
			}
		}
	}
	accounts := make([]domain.AccountKey, 0, len(deltas))
	for key := range deltas {
		accounts = append(accounts, key)
	}
	slices.SortFunc(accounts, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	for _, key := range accounts {
		if err := b.adjustAccountIncarnationCounts(key, deltas[key]); err != nil {
			return err
		}
	}

	return nil
}

func (b *accountLifecycle) adjustAccountIncarnationCounts(key domain.AccountKey, delta incarnationVolumeDelta) error {
	row, err := b.derived.AccountIncarnations.Get(key)
	if errors.Is(err, domain.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if delta.rows < 0 && uint64(-delta.rows) > row.GetVolumeCount() {
		return errors.New("account incarnation volume count underflow")
	}
	count := row.GetVolumeCount()
	if delta.rows < 0 {
		count -= uint64(-delta.rows)
	} else {
		count += uint64(delta.rows)
	}
	live, closes, err := accounttype.ResolveOrderBoundary(row.GetLiveVolumeCount(), delta.live, row.GetPersistence())
	if err != nil {
		return err
	}
	// Non-persisted transient counters are still usable by later orders in
	// this atomic batch. They must balance before commit, and keep metadata
	// visible until their logical balance reaches zero.
	if b.ephemeral != nil {
		if account := b.ephemeral.accounts[key]; account != nil && account.transientLive > 0 {
			closes = false
		}
	}
	if closes {
		b.derived.AccountIncarnations.Delete(key)
		b.closedAccounts = append(b.closedAccounts, accountClosure{AccountKey: key})

		return nil
	}
	if count != row.GetVolumeCount() || live != row.GetLiveVolumeCount() {
		updated := row.CloneVT()
		updated.VolumeCount = count
		updated.LiveVolumeCount = live
		b.derived.AccountIncarnations.Put(key, updated)
	}

	return nil
}

func accumulateIncarnationVolumeDeltas(deltas map[domain.AccountKey]incarnationVolumeDelta, part volumePartitionResult) {
	for _, update := range part.kept {
		delta := deltas[update.Key.AccountKey]
		if !update.Old.IsDefined() {
			delta.rows++
		}
		oldLive := update.Old.IsDefined() && !isVolumeZeroBalance(update.Old.Value())
		newLive := !isVolumeZeroBalance(update.New)
		if oldLive != newLive {
			if newLive {
				delta.live++
			} else {
				delta.live--
			}
		}
		deltas[update.Key.AccountKey] = delta
	}
	for _, update := range part.purged {
		delta := deltas[update.Key.AccountKey]
		if update.Old.IsDefined() {
			delta.rows--
			if !isVolumeZeroBalance(update.Old.Value()) {
				delta.live--
			}
		} else {
			// A newly created and purged cell still closes an empty incarnation.
			delta.rows += 0
		}
		deltas[update.Key.AccountKey] = delta
	}
}

// Only addresses that can be EPHEMERAL in this proposal enter this overlay.
// Ordinary NORMAL and TRANSIENT accounts retain proposal-boundary finalization.
// The journals retain the accounting effects of closed incarnations, whose
// current-state rows are absent from the final write set.
type ephemeralIncarnations struct {
	accounts           map[domain.AccountKey]*ephemeralAccount
	purged             map[domain.VolumeKey]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
	logical, persisted []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
}

type ephemeralAccount struct {
	volumes       map[domain.VolumeKey]ephemeralVolume
	metadata      map[domain.MetadataKey]struct{}
	created       bool
	transientLive uint64 // Non-persisted cells with a pending nonzero balance.
}

type ephemeralVolume struct {
	value                      *raftcmdpb.VolumePair
	persistence                commonpb.AccountTypePersistence
	persisted, transientExempt bool
}

// Include future EPHEMERAL patterns so earlier NORMAL writes to a conversion
// candidate are counted under their own coverage. A metadata-only conversion
// must not reread those earlier volume keys through its narrower scope.
func (b *accountLifecycle) prepareAccountTypes(orders []*raftcmdpb.Order) {
	b.futureEphemeralTypes = accounttype.CollectEphemeralCandidates(orders)
}

func (b *accountLifecycle) tracksEphemeral(key domain.AccountKey) bool {
	return b.ephemeral != nil && b.ephemeral.accounts[key] != nil
}

func (b *accountLifecycle) completeOrder(scope processing.Scope, log *commonpb.Log, effects *processing.AccountEffects, date *commonpb.Timestamp, sentinelMode bool) domain.Describable {
	if log.GetPayload().GetApply().GetLog().GetData().GetOrderSkipped() != nil {
		return nil
	}

	if effects == nil {
		return domain.StoreFailure("finalizing account effects", errors.New("invariant: successful order has no account effects"))
	}
	if len(effects.Volumes) == 0 && len(effects.Metadata) == 0 {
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
	volumesByAccount := make(map[domain.AccountKey][]domain.VolumeKey)
	for key := range effects.Volumes {
		volumesByAccount[key.AccountKey] = append(volumesByAccount[key.AccountKey], key)
		touched[key.AccountKey] = false
	}
	for account, writes := range effects.Metadata {
		if _, ok := touched[account]; !ok {
			touched[account] = false
		}
		for _, write := range writes {
			touched[account] = touched[account] || !write.Deleted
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
			first = date
		}
		_, ownerErr := b.derived.AccountIncarnations.Get(key)
		if ownerErr != nil && !errors.Is(ownerErr, domain.ErrNotFound) {
			return domain.StoreFailure("reading ephemeral owner", ownerErr)
		}
		if err := b.ensureAccountIncarnation(scope, key, mode, log.GetSequence(), touched[key], first, date); err != nil {
			return err
		}
		account.created = account.created || errors.Is(ownerErr, domain.ErrNotFound)
		part := volumePartitionResult{}
		var updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]
		keys := volumesByAccount[key]
		slices.SortFunc(keys, compareVolumeKeys)
		for _, volume := range keys {
			if err := scope.CheckCoverage(dal.SubAttrVolume, volume); err != nil {
				return domain.StoreFailure("checking ephemeral volume coverage", err)
			}
			before, known := account.volumes[volume]
			write := effects.Volumes[volume]
			if write.After == nil {
				return domain.StoreFailure("finalizing volume effect", errors.New("invariant: successful volume effect has no final value"))
			}
			value := write.After
			if !known {
				before.value, before.persisted = write.Before, write.Before != nil
			}
			update := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: volume, CanonicalKey: volume.Bytes(), New: value}
			if before.value != nil {
				update.Old = kv.Some(before.value)
			}
			identity, _, err := b.derived.accountCacheIdentity(key, update.CanonicalKey)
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
				b.derived.Volumes.Delete(volume)
			default:
				part.kept = append(part.kept, update)
			}
			wasPending := before.persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !before.persisted && !isVolumeZeroBalance(before.value)
			isPending := after.persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !after.persisted && !isVolumeZeroBalance(after.value)
			if wasPending && !isPending {
				if account.transientLive == 0 {
					return domain.StoreFailure("updating transient live cells", errors.New("invariant: transient live count underflow"))
				}
				account.transientLive--
			} else if !wasPending && isPending {
				account.transientLive++
			}
			// A transient overlay does not replace the durable row. Retain any
			// earlier deletion until a kept write actually supersedes it.
			if after.persisted {
				delete(b.ephemeral.purged, volume)
			}
			account.volumes[volume] = after
			updates = append(updates, logical)
		}
		for metadata := range effects.Metadata[key] {
			account.metadata[metadata] = struct{}{}
		}
		deltas := make(map[domain.AccountKey]incarnationVolumeDelta)
		accumulateIncarnationVolumeDeltas(deltas, part)
		closedBefore := len(b.closedAccounts)
		if err := b.adjustAccountIncarnationCounts(key, deltas[key]); err != nil {
			return domain.StoreFailure("updating ephemeral live cells", err)
		}
		b.ephemeral.logical = append(b.ephemeral.logical, updates...)
		if sentinelMode {
			b.ephemeral.persisted = append(b.ephemeral.persisted, part.kept...)
			b.ephemeral.persisted = append(b.ephemeral.persisted, part.purged...)
		}
		for _, update := range part.purged {
			b.ephemeral.purged[update.Key] = update
		}
		if len(b.closedAccounts) != closedBefore {
			for volume, cell := range account.volumes {
				delete(b.derived.Volumes.DirtyValues(), volume)
				delete(b.derived.Volumes.DirtyDeletions(), volume)
				cell.value, cell.persisted, cell.transientExempt = nil, false, false
				account.volumes[volume] = cell
			}
			for metadata := range account.metadata {
				delete(b.derived.AccountMetadata.DirtyValues(), metadata)
				delete(b.derived.AccountMetadata.DirtyDeletions(), metadata)
			}
			clear(account.metadata)
			delete(b.firstUsages, key)
		}
		if row, ok := b.derived.AccountIncarnations.DirtyValues()[key]; ok && account.created && row.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && row.GetInsertedAt() == nil {
			hasMetadata := false
			for metadata := range account.metadata {
				if _, ok := b.derived.AccountMetadata.DirtyValues()[metadata]; ok {
					hasMetadata = true

					break
				}
			}
			if !hasMetadata {
				delete(b.derived.AccountIncarnations.DirtyValues(), key)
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

func (b *accountLifecycle) ordinaryPartition(part volumePartitionResult) volumePartitionResult {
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

func (b *accountLifecycle) logicalVolumeUpdates(final []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]) []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair] {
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

func (b *accountLifecycle) reset() {
	b.gatedLedgerTypes = nil
	b.ephemeral = nil
	b.futureEphemeralTypes = nil
	clear(b.firstUsages)
	b.closedAccounts = b.closedAccounts[:0]
	clear(b.purgedByLog)
	b.purgedByLog = b.purgedByLog[:0]
	b.newKeptByLog = nil
	b.ephemeralByLog = nil
}

// prepareDrain retains per-order removals for the resolved purge output instead
// of letting the generic overlay merge tombstone them prematurely.
func (b *accountLifecycle) prepareDrain() {
	if b.ephemeral != nil {
		for key := range b.derived.Volumes.DirtyDeletions() {
			if b.ephemeral.accounts[key.AccountKey] != nil {
				delete(b.derived.Volumes.DirtyDeletions(), key)
			}
		}
	}
}

func (b *accountLifecycle) resolveVolumes(updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], sentinelMode bool) (accountVolumeEffects, error) {
	result := accountVolumeEffects{}
	var err error
	result.final, err = b.partitionVolumes(updates)
	if err != nil {
		return result, fmt.Errorf("partitioning volumes: %w", err)
	}
	if b.ephemeral != nil {
		start := len(result.final.purged)
		for _, update := range b.ephemeral.purged {
			result.final.purged = append(result.final.purged, update)
		}
		result.cacheUpdates = result.final.purged[start:]
	}
	result.annotations = b.ordinaryPartition(result.final)
	if err := b.adjustIncarnationVolumeCounts(result.annotations); err != nil {
		return result, fmt.Errorf("adjusting account incarnation volume counts: %w", err)
	}
	if len(b.closedAccounts) > 0 {
		closed := make(map[domain.AccountKey]struct{}, len(b.closedAccounts))
		for _, account := range b.closedAccounts {
			if _, exists := closed[account.AccountKey]; !exists {
				closed[account.AccountKey] = struct{}{}
				result.accountDeletions = append(result.accountDeletions, account.AccountKey)
			}
		}
		// The account range tombstone below removes both old and newly staged
		// primary metadata. Do not merge new metadata under the absent
		// incarnation's canonical cache identity: that would revive it on a
		// later re-fund.
		for key := range b.derived.AccountMetadata.DirtyValues() {
			if _, ok := closed[key.AccountKey]; ok && !b.tracksEphemeral(key.AccountKey) {
				delete(b.derived.AccountMetadata.DirtyValues(), key)
			}
		}
		for key := range b.derived.AccountMetadata.DirtyDeletions() {
			if _, ok := closed[key.AccountKey]; ok && !b.tracksEphemeral(key.AccountKey) {
				delete(b.derived.AccountMetadata.DirtyDeletions(), key)
			}
		}
	}

	result.logical = b.logicalVolumeUpdates(updates)
	if sentinelMode {
		result.persisted = append(result.persisted, result.annotations.kept...)
		result.persisted = append(result.persisted, result.annotations.purged...)
		if b.ephemeral != nil {
			result.persisted = append(result.persisted, b.ephemeral.persisted...)
		}
	}

	return result, nil
}

// partitionVolumes splits volume updates into kept, purged, and transient sets.
//
// Account types are read from b.gatedLedgerTypes, which ValidateTransientVolumes
// resolves through the gated Scope before Merge runs. partitionVolumes performs
// no ledger read of its own: it executes at Merge time, past the per-order
// coverage gate, so a direct Derived.Ledgers read here would classify volumes
// off keys the proposal never declared (invariant #9). A ledger missing from the
// map is an invariant violation, not an expected miss — see the hard fail below.
//
//   - NORMAL accounts: always kept
//   - EPHEMERAL accounts with zero balance: purged (deleted from Pebble)
//   - EPHEMERAL accounts with non-zero balance: kept
//   - TRANSIENT accounts with a persisted row (defined Old, from before the
//     transient pattern started matching them): mirror EPHEMERAL — kept while
//     the running cumulative is still unbalanced, purged once it is at zero
//     balance. Steady-state TRANSIENT (undefined Old: never persisted, or
//     already purged): never written to Pebble.
func (b *accountLifecycle) partitionVolumes(
	updates []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair],
) (volumePartitionResult, error) {
	result := volumePartitionResult{
		kept: make([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], 0, len(updates)),
	}

	for _, update := range updates {
		// Account types come from ValidateTransientVolumes' gated resolution,
		// never from a raw Derived.Ledgers read: the classification below picks
		// which volumes are written to Pebble and which are purged, so it must
		// be driven by proposal-declared, coverage-gated data (invariant #9).
		entry, ok := b.gatedLedgerTypes[update.Key.LedgerName]
		if !ok {
			// Impossible by design: ValidateTransientVolumes runs before Merge
			// on the order path and covers exactly this key set (it walks the
			// same DirtyValues() map Merge drains), and only order handlers
			// write volumes — so a technical-only proposal reaches Merge with
			// none. A miss therefore means the gated pass did not run over this
			// key, and silently defaulting to "kept" would let an ungated
			// classification decide Pebble contents (invariant #7).
			return volumePartitionResult{}, fmt.Errorf(
				"invariant: volume update for ledger %q whose account types were never resolved through the gated scope",
				update.Key.LedgerName,
			)
		}

		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if entry.found {
			if matched := accounttype.FindMatchingType(update.Key.Account, entry.compiled); matched != nil {
				persistence = matched.GetPersistence()
			}
		}
		if b.tracksEphemeral(update.Key.AccountKey) {
			cell, ok := b.ephemeral.accounts[update.Key.AccountKey].volumes[update.Key]
			if !ok {
				return volumePartitionResult{}, fmt.Errorf("invariant: tracked volume %v has no incarnation transition", update.Key)
			}
			persistence = cell.persistence
		}
		switch persistence {
		case commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT:
			// A defined Old means a persisted row exists from before the
			// transient pattern started matching the account (funded under a
			// default-normal policy — its balance may already sit at zero,
			// e.g. after a revert, or it may be a {0, 0} row from a
			// zero-amount posting). Mirror the ephemeral lifecycle: keep the
			// running cumulative in 0xF1 while it's still unbalanced; purge
			// once it is at zero balance, deleting the row. Absent and
			// previously purged cells are tombstoned, so Old is undefined
			// even before cache rotation.
			persisted := update.Old.IsDefined()
			if b.tracksEphemeral(update.Key.AccountKey) {
				persisted = b.ephemeral.accounts[update.Key.AccountKey].volumes[update.Key].persisted
			}
			if persisted {
				if isVolumeZeroBalance(update.New) {
					result.purged = append(result.purged, update)
				} else {
					result.kept = append(result.kept, update)
				}
			} else {
				result.transient = append(result.transient, update)
			}

		case commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL:
			if isVolumeZeroBalance(update.New) {
				result.purged = append(result.purged, update)
			} else {
				result.kept = append(result.kept, update)
			}

		default:
			result.kept = append(result.kept, update)
		}
	}

	return result, nil
}

// storageFault pairs a "should-not-happen" storage/coverage failure hit during
// transient validation with the dirty-volume key that produced it, so
// ValidateTransientVolumes can pick a deterministic one (smallest key) to
// surface even though DirtyValues() ranges in Go's randomized map order.
type storageFault struct {
	key domain.VolumeKey
	err domain.Describable
}

// gatedLedgerType records one ledger's account types as resolved through the
// gated Scope. found distinguishes "the gate resolved this ledger to
// ErrNotFound" (a genuine absence, compiled is nil) from "no entry at all"
// (the gated pass never covered this key) — a distinction partitionVolumes
// needs, since only the latter is an invariant violation.
type gatedLedgerType struct {
	compiled []accounttype.CompiledType
	found    bool
}

// ValidateTransientVolumes checks that all transient account volumes have zero balance.
// Must be called after ProcessOrders and before Commit, so that failures are
// treated as business errors (rejected proposals) rather than fatal FSM errors.
//
// The end-of-batch zero-balance check only applies when the base volume (before
// this batch) is itself zero-balance or absent — the steady-state transient case.
// Pre-existing non-zero volumes (from before the transient pattern started matching
// the account) are exempt: partitionVolumes routes those batches to the ephemeral-
// mirror lifecycle (kept while unbalanced, purged once the running cumulative
// returns to zero), so a balance check here would double-up with that flow.
//
// The scope parameter is the gated processing.Scope the rest of the proposal
// used — coverage checks on ledger reads here go through the same gate as
// every handler-level read so a missing ledger declaration surfaces as
// *ErrCoverageMiss instead of an opaque "ledger not found" skip.
func (b *accountLifecycle) ValidateTransientVolumes(scope processing.Scope) domain.Describable {
	// Retained by the lifecycle component rather than kept local: partitionVolumes
	// consumes it at Merge time so the same gated resolution drives both the
	// zero-balance assertion here and the persistence classification there,
	// with a single ledger read per proposal.
	b.gatedLedgerTypes = make(map[string]gatedLedgerType)

	var (
		storageFaults []storageFault
		offenders     []domain.VolumeKey
	)
	for key, vol := range b.derived.Volumes.DirtyValues() {
		entry, ok := b.gatedLedgerTypes[key.LedgerName]
		if !ok {
			info, err := scope.Ledgers().Get(domain.LedgerKey{Name: key.LedgerName})
			if errors.Is(err, domain.ErrNotFound) {
				// Record the gate's verdict (found:false) instead of just
				// skipping: partitionVolumes must be able to tell this genuine
				// absence apart from a key the gated pass never covered.
				b.gatedLedgerTypes[key.LedgerName] = gatedLedgerType{}

				continue
			}

			if err != nil {
				storageFaults = append(storageFaults, storageFault{key, domain.StoreFailure("loading ledger for transient volume validation", err)})

				continue
			}

			entry = gatedLedgerType{
				compiled: accounttype.CompileTypes(info.Mutate().GetAccountTypes()),
				found:    true,
			}
			b.gatedLedgerTypes[key.LedgerName] = entry
		}

		if !entry.found {
			continue
		}

		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, entry.compiled); matched != nil {
			persistence = matched.GetPersistence()
		}
		if b.tracksEphemeral(key.AccountKey) {
			cell, ok := b.ephemeral.accounts[key.AccountKey].volumes[key]
			if !ok {
				return domain.StoreFailure("validating ephemeral volume", errors.New("invariant: tracked volume has no incarnation transition"))
			}
			persistence = cell.persistence
		}
		if persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			continue
		}

		// Check if the parent KeyStore has a pre-existing non-zero volume.
		// If so, the account had volumes before being marked transient —
		// skip the zero-balance assertion.
		//
		// We need the BASE volume (pre-batch), not the in-batch overlay.
		// Both the volume and its account incarnation are declared before
		// resolving the lifetime-scoped cache identity.
		if err := scope.CheckCoverage(dal.SubAttrVolume, key); err != nil {
			storageFaults = append(storageFaults, storageFault{key, domain.StoreFailure("coverage check on transient base volume", err)})

			continue
		}
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key.AccountKey); err != nil {
			storageFaults = append(storageFaults, storageFault{key, domain.StoreFailure("coverage check on transient base incarnation", err)})

			continue
		}

		if b.tracksEphemeral(key.AccountKey) {
			// A per-order purge ends the old cell's exemption even when its
			// pre-proposal cache entry is still present under the same owner.
			if b.ephemeral.accounts[key.AccountKey].volumes[key].transientExempt {
				continue
			}
		} else {
			baseVol, baseErr := b.derived.Volumes.GetBase(key)
			if baseErr != nil && !errors.Is(baseErr, domain.ErrNotFound) {
				// A non-ErrNotFound fault means the base read failed — the
				// zero-balance assertion below would run on an unread base and
				// mis-decide the proposal. Surface it loudly rather than
				// silently treating the base as absent (invariant #7).
				storageFaults = append(storageFaults, storageFault{key, domain.StoreFailure("reading transient base volume", baseErr)})

				continue
			}

			if baseErr == nil && !isVolumeZeroBalance(baseVol) {
				// Pre-existing non-zero base — exempt from the end-of-batch
				// zero-balance assertion (handled by the ephemeral-mirror flow).
				continue
			}
		}

		// ErrNotFound or a nil-and-zero base: steady-state transient — the
		// cumulative must be back to zero by end of batch.
		if !isVolumeZeroBalance(vol) {
			offenders = append(offenders, key)
		}
	}

	// A storage/coverage fault means the check could not run correctly for at
	// least one key, so surface it ahead of any business offender. Pick the
	// (Account, Asset, Color, LedgerName)-smallest so the choice is
	// deterministic (compareVolumeKeys — same order both call sites use).
	if len(storageFaults) > 0 {
		return slices.MinFunc(storageFaults, func(a, b storageFault) int {
			return compareVolumeKeys(a.key, b.key)
		}).err
	}

	if len(offenders) == 0 {
		return nil
	}

	// One error listing every offending account, sorted by (Account, Asset,
	// Color, LedgerName) and deduplicated to (Account, Asset, Color)
	// granularity — the identity the error exposes. Color is part of the
	// identity: two color buckets of the same (account, asset) are distinct
	// transient cells and must not fuse into one offender (matches the
	// checker's exclusion set, which keys on Color — checker.go). Sorting
	// only the offenders (usually zero) keeps the byte-determinism guarantee
	// off the happy path.
	slices.SortFunc(offenders, compareVolumeKeys)
	accounts := make([]domain.AccountAssetKey, 0, len(offenders))
	for _, key := range offenders {
		account := domain.AccountAssetKey{Account: key.Account, Asset: key.Asset, Color: key.Color}
		if n := len(accounts); n > 0 && accounts[n-1] == account {
			continue
		}

		accounts = append(accounts, account)
	}

	return &domain.ErrTransientAccountNonZero{Accounts: accounts}
}

// annotateLogs maps per-order volume changes onto fresh logs, skipping replays.
func (b *accountLifecycle) annotateLogs(partResult volumePartitionResult, logsOrRefs []*raftcmdpb.CreatedLogOrReference, slots [][]domain.VolumeKey) ([]*commonpb.Log, error) {
	// Build createdLogs (skipping idempotency replays) and inject the
	// per-log volume annotation lists before persisting. Three disjoint
	// sets — draining-purged, new-kept, and pure-ephemeral — are
	// intersected with each order's touched volume slots to produce the
	// per-log subsets. Order-indexed so the mapping uses the loop's i,
	// not the createdLogs append index.
	//
	// The three-way split (vs. the earlier two-list encoding that
	// duplicated ephemeral tuples across new_volumes and purged_volumes)
	// keeps ephemeral-heavy workloads from paying 2× bytes on the log
	// payload — see EN-1422.
	ephemeralSet, drainingSet := splitPurged(partResult.purged)
	newKeptSet := makeNewKeptKeySet(partResult.kept)

	b.purgedByLog = buildTouchedByLog(slots, drainingSet)
	b.newKeptByLog = buildTouchedByLog(slots, newKeptSet)
	b.ephemeralByLog = buildTouchedByLog(slots, ephemeralSet)

	createdLogs := make([]*commonpb.Log, 0, len(logsOrRefs))
	for i, lr := range logsOrRefs {
		log := lr.GetCreatedLog()
		if log == nil {
			// Idempotency replay (ReferenceSequence) — no fresh log to
			// persist, and the prior log already carries any purged
			// accounts from its original batch.
			continue
		}

		hasPurged := i < len(b.purgedByLog) && len(b.purgedByLog[i]) > 0
		hasNewKept := i < len(b.newKeptByLog) && len(b.newKeptByLog[i]) > 0
		hasEphemeral := i < len(b.ephemeralByLog) && len(b.ephemeralByLog[i]) > 0

		if hasPurged || hasNewKept || hasEphemeral {
			apply := log.GetPayload().GetApply()
			if apply == nil {
				return nil, fmt.Errorf("invariant: order %d produced volume annotations but its log payload is not an ApplyLedgerLog (payload=%T)",
					i, log.GetPayload())
			}
			ledgerLog := apply.GetLog()
			if ledgerLog == nil {
				return nil, fmt.Errorf("invariant: order %d produced volume annotations but its ApplyLedgerLog carries no LedgerLog", i)
			}
			if hasPurged {
				ledgerLog.PurgedVolumes = append(ledgerLog.PurgedVolumes, b.purgedByLog[i]...)
			}
			if hasNewKept {
				ledgerLog.NewKeptVolumes = append(ledgerLog.NewKeptVolumes, b.newKeptByLog[i]...)
			}
			if hasEphemeral {
				ledgerLog.EphemeralVolumes = append(ledgerLog.EphemeralVolumes, b.ephemeralByLog[i]...)
			}
		}

		if b.ephemeral != nil {
			if ledgerLog := log.GetPayload().GetApply().GetLog(); ledgerLog != nil {
				compare := func(a, c *commonpb.TouchedVolume) int {
					return cmp.Or(cmp.Compare(a.GetAccount(), c.GetAccount()), cmp.Compare(a.GetAsset(), c.GetAsset()), cmp.Compare(a.GetColor(), c.GetColor()))
				}
				slices.SortFunc(ledgerLog.GetNewKeptVolumes(), compare)
				slices.SortFunc(ledgerLog.GetPurgedVolumes(), compare)
				slices.SortFunc(ledgerLog.GetEphemeralVolumes(), compare)
			}
		}

		createdLogs = append(createdLogs, log)
	}
	if len(b.closedAccounts) > 0 {
		lastApply := make(map[string]*commonpb.LedgerLog)
		for _, log := range createdLogs {
			if apply := log.GetPayload().GetApply(); apply != nil && apply.GetLog() != nil {
				lastApply[apply.GetLedgerName()] = apply.GetLog()
			}
		}
		for _, account := range b.closedAccounts {
			if b.tracksEphemeral(account.AccountKey) {
				continue
			}
			ledgerLog := lastApply[account.LedgerName]
			if ledgerLog == nil {
				return nil, fmt.Errorf("invariant: purged account %q has no ledger log in its proposal", account.Account)
			}
			ledgerLog.PurgedAccounts = append(ledgerLog.PurgedAccounts, account.Account)
		}
	}

	return createdLogs, nil
}
