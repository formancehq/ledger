package admission

import (
	"maps"
	"math/big"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// batchAccountLifecycles mirrors account closure for subsequent dependency
// discovery. It uses persisted live-cell counts plus touched-cell transitions;
// it never enumerates an account's assets or metadata from storage.
type batchAccountLifecycles struct {
	compiled        map[string][]accounttype.CompiledType
	dirtyVolumes    map[domain.VolumeKey]struct{}
	dirtyAccounts   map[domain.AccountKey]struct{}
	balances        map[domain.VolumeKey]*big.Int
	live            map[domain.AccountKey]uint64
	metadata        map[domain.AccountKey]map[domain.MetadataKey]struct{}
	clearedMetadata map[domain.AccountKey]bool
	types           map[string]map[string]*commonpb.AccountType
}

func (b *batchEffects) accountLifecycles() *batchAccountLifecycles {
	if b.lifecycle == nil {
		b.lifecycle = &batchAccountLifecycles{
			compiled:        make(map[string][]accounttype.CompiledType),
			dirtyVolumes:    make(map[domain.VolumeKey]struct{}),
			dirtyAccounts:   make(map[domain.AccountKey]struct{}),
			balances:        make(map[domain.VolumeKey]*big.Int),
			live:            make(map[domain.AccountKey]uint64),
			metadata:        make(map[domain.AccountKey]map[domain.MetadataKey]struct{}),
			clearedMetadata: make(map[domain.AccountKey]bool),
			types:           make(map[string]map[string]*commonpb.AccountType),
		}
	}

	return b.lifecycle
}

func (b *batchEffects) touchAccountMetadata(key domain.MetadataKey) {
	l := b.accountLifecycles()
	l.dirtyAccounts[key.AccountKey] = struct{}{}
	if l.metadata[key.AccountKey] == nil {
		l.metadata[key.AccountKey] = make(map[domain.MetadataKey]struct{})
	}
	l.metadata[key.AccountKey][key] = struct{}{}
}

func (b *batchEffects) accountTypes(a *Admission, ledger string) (map[string]*commonpb.AccountType, error) {
	l := b.accountLifecycles()
	if types, ok := l.types[ledger]; ok {
		return types, nil
	}
	info, err := a.attrs.Ledger.Get(a.store, (domain.LedgerKey{Name: ledger}).Bytes())
	if err != nil {
		return nil, err
	}
	types := make(map[string]*commonpb.AccountType)
	if info != nil {
		maps.Copy(types, info.GetAccountTypes())
	}
	l.types[ledger] = types

	return types, nil
}

func (b *batchEffects) observeAccountTypes(a *Admission, order *raftcmdpb.Order) error {
	if !b.trackAccountLifecycles {
		return nil
	}
	ls := order.GetLedgerScoped()
	if ls == nil {
		return nil
	}
	if create := ls.GetCreateLedger(); create != nil {
		types := make(map[string]*commonpb.AccountType, len(create.GetAccountTypes()))
		maps.Copy(types, create.GetAccountTypes())
		b.accountLifecycles().types[ls.GetLedger()] = types
		delete(b.lifecycle.compiled, ls.GetLedger())
	}
	apply := ls.GetApply()
	if added := apply.GetAddAccountType(); added != nil {
		types, err := b.accountTypes(a, ls.GetLedger())
		if err != nil {
			return err
		}
		typ := added.GetAccountType()
		types[typ.GetName()] = typ
		delete(b.lifecycle.compiled, ls.GetLedger())
	}
	if removed := apply.GetRemoveAccountType(); removed != nil {
		types, err := b.accountTypes(a, ls.GetLedger())
		if err != nil {
			return err
		}
		delete(types, removed.GetName())
		delete(b.lifecycle.compiled, ls.GetLedger())
	}

	return nil
}

func (b *batchEffects) finalizeAccountLifecycles(a *Admission) error {
	l := b.lifecycle
	if l == nil {
		return nil
	}
	for key := range l.dirtyAccounts {
		if _, ok := l.live[key]; ok {
			continue
		}
		row, err := a.attrs.AccountIncarnation.Get(a.store, key.Bytes())
		if err != nil {
			return err
		}
		l.live[key] = row.GetLiveVolumeCount()
	}
	for key := range l.dirtyVolumes {
		before, known := l.balances[key]
		if !known {
			row, err := a.attrs.Volume.Get(a.store, key.Bytes())
			if err != nil {
				return err
			}
			before = new(big.Int)
			if row != nil {
				before.Sub(row.GetInput().ToBigInt(), row.GetOutput().ToBigInt())
			}
		}
		source := admissionValueSource{admission: a, ledgerName: key.LedgerName, effects: b}
		after, err := source.Balance(key.Account, key.Asset, key.Color)
		if err != nil {
			return err
		}
		if before.Sign() == 0 && after.Sign() != 0 {
			l.live[key.AccountKey]++
		}
		if before.Sign() != 0 && after.Sign() == 0 {
			// Admission may observe concurrent proposals between its reads. Let
			// apply's bound inputs decide that stale view rather than underflow.
			if l.live[key.AccountKey] > 0 {
				l.live[key.AccountKey]--
			}
		}
		l.balances[key] = after
	}
	for key := range l.dirtyAccounts {
		types, err := b.accountTypes(a, key.LedgerName)
		if err != nil {
			return err
		}
		compiled, ok := l.compiled[key.LedgerName]
		if !ok {
			compiled = accounttype.CompileTypes(types)
			l.compiled[key.LedgerName] = compiled
		}
		matched := accounttype.FindMatchingType(key.Account, compiled)
		if matched == nil || matched.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL || l.live[key] != 0 {
			continue
		}
		l.clearedMetadata[key] = true
		for metadataKey := range l.metadata[key] {
			delete(b.metadataWrites, metadataKey)
		}
		delete(l.metadata, key)
	}
	clear(l.dirtyAccounts)
	clear(l.dirtyVolumes)

	return nil
}
