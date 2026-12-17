package state

import (
	"cmp"
	"errors"
	"fmt"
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

// prepareAccountTypes routes addresses that can become ephemeral through the
// per-order path from their first touch. It inspects only committed order data;
// the current chart is still read through each order's normal coverage gate.
// TRANSIENT types retain their existing per-order processing.
func (b *WriteSet) prepareAccountTypes(orders []*raftcmdpb.Order) {
	add := func(ledger string, typ *commonpb.AccountType) {
		if typ == nil || typ.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL {
			return
		}
		if b.futureAccountTypes == nil {
			b.futureAccountTypes = make(map[string][]accounttype.CompiledType)
		}
		// Compile separately: a name can be removed and re-added with another
		// pattern in the same batch, and both patterns must be retained.
		b.futureAccountTypes[ledger] = append(b.futureAccountTypes[ledger], accounttype.CompileTypes(map[string]*commonpb.AccountType{typ.GetName(): typ})...)
	}
	for _, order := range orders {
		ls := order.GetLedgerScoped()
		for _, typ := range ls.GetCreateLedger().GetAccountTypes() {
			add(ls.GetLedger(), typ)
		}
		add(ls.GetLedger(), ls.GetApply().GetAddAccountType().GetAccountType())
	}
}

func (b *WriteSet) requiresOrderFinalization(key domain.AccountKey) bool {
	l := b.lifecycle
	if required, known := l.perOrder[key]; known {
		return required
	}
	required := false
	for _, typ := range l.charts[key.LedgerName].compiled {
		if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL {
			continue
		}
		if _, matches := accounttype.MatchAddress(key.Account, typ.Segments); matches {
			required = true

			break
		}
	}
	if !required {
		required = accounttype.FindMatchingType(key.Account, b.futureAccountTypes[key.LedgerName]) != nil
	}
	l.perOrder[key] = required

	return required
}

// observeBatchAccount preserves the opening order's birth and collects only
// the existing account date summary. Ordinary accounts have no per-order
// volume partition, live-cell reduction, closure or recreation state.
func (b *WriteSet) observeBatchAccount(scope processing.Scope, key domain.AccountKey, sequence uint64) domain.Describable {
	if b.lifecycle.persistence[key] != commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL {
		return domain.StoreFailure("routing account finalization", errors.New("invariant: non-normal account was not routed through order finalization"))
	}
	if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
		return domain.StoreFailure("checking batch account coverage", err)
	}
	first := b.firstUsages[key]
	if first == nil {
		first = b.Date
	}
	if prior, seen := b.batchFirstUsages[key]; seen {
		if first.GetData() < prior.GetData() {
			b.batchFirstUsages[key] = first
		}

		return nil
	}
	if err := b.ensureAccountIncarnation(scope, key, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, sequence, true, first, b.Date); err != nil {
		return err
	}
	if b.batchFirstUsages == nil {
		b.batchFirstUsages = make(map[domain.AccountKey]*commonpb.Timestamp)
	}
	b.batchFirstUsages[key] = first

	return nil
}

// finalizeBatchAccounts uses the ordinary final write set, under proposal-wide
// coverage. No earlier order's keys are reread through a later order's scope.
func (b *WriteSet) finalizeBatchAccounts(scope processing.Scope) domain.Describable {
	if len(b.batchFirstUsages) == 0 {
		return nil
	}
	keys := make([]domain.VolumeKey, 0)
	for key := range b.Derived.Volumes.DirtyValues() {
		if _, ordinary := b.batchFirstUsages[key.AccountKey]; ordinary {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, compareVolumeKeys)
	updates := make([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair], 0, len(keys))
	for _, key := range keys {
		if err := scope.CheckCoverage(dal.SubAttrVolume, key); err != nil {
			return domain.StoreFailure("checking batch volume coverage", err)
		}
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key.AccountKey); err != nil {
			return domain.StoreFailure("checking batch volume owner coverage", err)
		}
		old, err := b.Derived.Volumes.GetBase(key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return domain.StoreFailure("reading batch base volume", err)
		}
		u := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: key, New: b.Derived.Volumes.DirtyValues()[key]}
		if old != nil {
			u.Old = kv.Some(old)
		}
		updates = append(updates, u)
		b.lifecycle.volumePersistence[key] = commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
	}
	deltas := make(map[domain.AccountKey]incarnationVolumeDelta)
	accumulateIncarnationVolumeDeltas(deltas, volumePartitionResult{kept: updates})
	accounts := make([]domain.AccountKey, 0, len(b.batchFirstUsages))
	for key := range b.batchFirstUsages {
		accounts = append(accounts, key)
	}
	slices.SortFunc(accounts, func(a, c domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, c.LedgerName), cmp.Compare(a.Account, c.Account))
	})
	for _, key := range accounts {
		if err := scope.CheckCoverage(dal.SubAttrAccountIncarnation, key); err != nil {
			return domain.StoreFailure("checking batch account coverage", err)
		}
		if err := b.adjustAccountIncarnationCounts(key, deltas[key], b.batchFirstUsages[key]); err != nil {
			return domain.StoreFailure("updating batch account counts", err)
		}
	}
	l := b.lifecycle
	l.batchVolumes = updates
	accumulateVolumeSums(&l.inputSum, &l.outputSum, updates)
	if b.fsm.sentinelMode {
		accumulateVolumeSums(&l.persistedInputSum, &l.persistedOutputSum, updates)
		if l.logicalDeltas == nil {
			l.logicalDeltas = make(map[domain.VolumeKey]*volumeDelta)
		}
		accumulateVolumeDeltas(l.logicalDeltas, updates)
	}
	clear(b.batchFirstUsages)

	return nil
}

// Sentinel mode keeps its intermediate-decrease diagnostic on ordinary writes;
// this diagnostic does not affect their persistence or batch bookkeeping.
func (b *WriteSet) observeBatchMonotonicity(key domain.VolumeKey) domain.Describable {
	l := b.lifecycle
	old, known := l.previous[key]
	if !known {
		var err error
		old, err = b.Derived.Volumes.GetBase(key)
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return domain.StoreFailure("reading sentinel batch base", err)
		}
	}
	value, err := b.Derived.Volumes.Get(key)
	if err != nil {
		return domain.StoreFailure("reading sentinel batch volume", err)
	}
	u := attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{Key: key, New: value}
	if old != nil {
		u.Old = kv.Some(old)
	}
	if len(l.decreased) == 0 && volumeUpdateDecreased(u) {
		l.decreased = append(l.decreased, u)
	}
	l.previous[key] = value

	return nil
}

// Ordinary cells can be created only once in a proposal. Stamp their first
// successful touch, preserving per-order usage annotations in mixed batches.
func (b *WriteSet) annotateBatchVolumes(logs []*raftcmdpb.CreatedLogOrReference) error {
	if b.lifecycle == nil {
		return nil
	}
	fresh := make(map[domain.VolumeKey]struct{})
	for _, u := range b.lifecycle.batchVolumes {
		if !u.Old.IsDefined() {
			fresh[u.Key] = struct{}{}
		}
	}
	if len(fresh) == 0 {
		return nil
	}
	for i, keys := range b.volumes.Slots() {
		var changed *commonpb.LedgerLog
		for _, key := range keys {
			if _, newCell := fresh[key]; !newCell {
				continue
			}
			if i >= len(logs) || logs[i].GetCreatedLog().GetPayload().GetApply().GetLog() == nil {
				return fmt.Errorf("invariant: ordinary volume has no successful log in slot %d", i)
			}
			changed = logs[i].GetCreatedLog().GetPayload().GetApply().GetLog()
			changed.NewKeptVolumes = append(changed.NewKeptVolumes, &commonpb.TouchedVolume{Account: key.Account, Asset: key.Asset, Color: key.Color})
			delete(fresh, key)
		}
		if changed != nil {
			slices.SortFunc(changed.GetNewKeptVolumes(), func(a, c *commonpb.TouchedVolume) int {
				return cmp.Or(cmp.Compare(a.GetAccount(), c.GetAccount()), cmp.Compare(a.GetAsset(), c.GetAsset()), cmp.Compare(a.GetColor(), c.GetColor()))
			})
		}
	}
	if len(fresh) != 0 {
		return errors.New("invariant: ordinary volume was not recorded by an order")
	}

	return nil
}
