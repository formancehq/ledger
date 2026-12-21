package admission

import (
	"cmp"
	"maps"
	"math/big"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// accountOrderEffects projects account closures for later Numscript orders.
// It reads only owners and cells touched by preceding orders.
type accountOrderEffects struct {
	pending  map[domain.AccountKey]struct{}
	active   map[domain.AccountKey]*accountOrderObservation
	closed   map[domain.AccountKey]struct{}
	charts   map[string]map[string]*commonpb.AccountType
	compiled map[string][]accounttype.CompiledType
}

type accountOrderObservation struct {
	live     uint64
	observed bool
	bases    map[domain.VolumeKey]*big.Int
	metadata map[domain.MetadataKey]struct{}
}

func newAccountOrderEffects(orders []*raftcmdpb.Order) *accountOrderEffects {
	for i, order := range orders {
		if i == 0 {
			continue
		}
		data := order.GetLedgerScoped().GetApply()
		create, execute := data.GetCreateTransaction(), data.GetExecuteNumscript()
		if create.GetScript().GetPlain() != "" || create.GetNumscriptReference().GetName() != "" ||
			execute.GetScript().GetPlain() != "" || execute.GetNumscriptReference().GetName() != "" {
			return &accountOrderEffects{
				pending:  make(map[domain.AccountKey]struct{}),
				active:   make(map[domain.AccountKey]*accountOrderObservation),
				closed:   make(map[domain.AccountKey]struct{}),
				charts:   make(map[string]map[string]*commonpb.AccountType),
				compiled: make(map[string][]accounttype.CompiledType),
			}
		}
	}

	return nil
}

func (e *accountOrderEffects) chart(a *Admission, ledger string) (map[string]*commonpb.AccountType, error) {
	if chart, found := e.charts[ledger]; found {
		return chart, nil
	}
	info, err := a.attrs.Ledger.Get(a.store, (domain.LedgerKey{Name: ledger}).Bytes())
	if err != nil {
		return nil, err
	}
	chart := maps.Clone(info.GetAccountTypes())
	if chart == nil {
		chart = make(map[string]*commonpb.AccountType)
	}
	e.charts[ledger] = chart

	return chart, nil
}

func (e *accountOrderEffects) touch(key domain.AccountKey) *accountOrderObservation {
	account := e.active[key]
	if account == nil {
		account = &accountOrderObservation{bases: make(map[domain.VolumeKey]*big.Int)}
		e.active[key] = account
	}
	e.pending[key] = struct{}{}

	return account
}

func (e *accountOrderEffects) touchMetadata(key domain.MetadataKey) {
	account := e.touch(key.AccountKey)
	if account.metadata == nil {
		account.metadata = make(map[domain.MetadataKey]struct{})
	}
	account.metadata[key] = struct{}{}
}

func (e *accountOrderEffects) touchVolume(key domain.VolumeKey) {
	account := e.touch(key.AccountKey)
	if _, found := account.bases[key]; !found {
		account.bases[key] = nil
	}
}

func (b *batchEffects) advanceAccountOrders(a *Admission) error {
	e := b.accounts
	if e == nil || len(e.pending) == 0 {
		return nil
	}
	keys := slices.SortedFunc(maps.Keys(e.pending), func(a, b domain.AccountKey) int {
		return cmp.Or(cmp.Compare(a.LedgerName, b.LedgerName), cmp.Compare(a.Account, b.Account))
	})
	for _, key := range keys {
		account := e.active[key]
		compiled, found := e.compiled[key.LedgerName]
		if !found {
			chart, err := e.chart(a, key.LedgerName)
			if err != nil {
				return err
			}
			compiled = accounttype.CompileTypes(chart)
			e.compiled[key.LedgerName] = compiled
		}
		matched := accounttype.FindMatchingType(key.Account, compiled)
		if matched == nil || matched.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			continue
		}
		_, closed := e.closed[key]
		if !account.observed {
			account.observed = true
			if !closed {
				row, err := a.attrs.AccountIncarnation.Get(a.store, key.Bytes())
				if err != nil {
					return err
				}
				account.live = row.GetLiveVolumeCount()
			}
		}

		var liveDelta int64
		for volume, base := range account.bases {
			delta := b.balanceDeltas[volume]
			if delta == nil || delta.Sign() == 0 {
				continue
			}
			if base == nil {
				base = new(big.Int)
				if !closed {
					pair, err := a.attrs.Volume.Get(a.store, volume.Bytes())
					if err != nil {
						return err
					}
					base.Sub(pair.GetInput().ToBigInt(), pair.GetOutput().ToBigInt())
				}
				account.bases[volume] = base
			}
			if base.Sign() != 0 {
				liveDelta--
			}
			if new(big.Int).Add(base, delta).Sign() != 0 {
				liveDelta++
			}
		}
		if liveDelta > 0 || uint64(-liveDelta) != account.live {
			continue
		}
		e.closed[key] = struct{}{}
		delete(e.active, key)
		for volume := range account.bases {
			delete(b.balanceDeltas, volume)
		}
		for meta := range account.metadata {
			delete(b.metadataWrites, meta)
		}
	}
	clear(e.pending)

	return nil
}

func (b *batchEffects) accountClosed(key domain.AccountKey) bool {
	if b == nil || b.accounts == nil {
		return false
	}

	_, closed := b.accounts.closed[key]

	return closed
}

func (b *batchEffects) reclassifyAccounts(a *Admission, ledger string, order *raftcmdpb.LedgerApplyOrder) error {
	chart, err := b.accounts.chart(a, ledger)
	if err != nil {
		return err
	}
	if added := order.GetAddAccountType(); added != nil {
		typ := added.GetAccountType()
		chart[typ.GetName()] = typ
	} else {
		delete(chart, order.GetRemoveAccountType().GetName())
	}
	delete(b.accounts.compiled, ledger)
	for key := range b.accounts.active {
		if key.LedgerName == ledger {
			b.accounts.pending[key] = struct{}{}
		}
	}

	return nil
}
