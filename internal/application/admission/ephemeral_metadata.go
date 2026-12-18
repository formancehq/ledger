package admission

import (
	"maps"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// ephemeralMetadata predicts only when earlier orders invalidate account
// metadata for later Numscript discovery. It never creates incarnations or
// writes storage. Ordinary addresses have no liveness or pending state here.
type ephemeralMetadata struct {
	charts   map[string]*ephemeralMetadataChart
	future   map[string][]accounttype.CompiledType
	pending  map[domain.AccountKey]map[domain.VolumeKey]struct{}
	accounts map[domain.AccountKey]*ephemeralMetadataAccount
	metadata map[domain.AccountKey]map[domain.MetadataKey]struct{}
}

type ephemeralMetadataChart struct {
	types    map[string]*commonpb.AccountType
	compiled []accounttype.CompiledType
}

type ephemeralMetadataAccount struct {
	live    uint64
	cells   map[domain.VolumeKey]bool
	cleared bool
}

func newEphemeralMetadata(orders []*raftcmdpb.Order) *ephemeralMetadata {
	p := &ephemeralMetadata{}
	add := func(ledger string, typ *commonpb.AccountType) {
		if typ.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			return
		}
		if p.future == nil {
			p.future = make(map[string][]accounttype.CompiledType)
		}
		// Retain every attempted pattern, including a name removed and re-added.
		p.future[ledger] = append(p.future[ledger], accounttype.CompileTypes(map[string]*commonpb.AccountType{typ.GetName(): typ})...)
	}
	for _, order := range orders {
		ls := order.GetLedgerScoped()
		for _, typ := range ls.GetCreateLedger().GetAccountTypes() {
			add(ls.GetLedger(), typ)
		}
		add(ls.GetLedger(), ls.GetApply().GetAddAccountType().GetAccountType())
	}

	return p
}

// observeAccountTypes runs before a successful order's effects are recorded.
// This keeps classification aligned with that order, including NORMAL overrides
// of an EPHEMERAL fallback. Skipped type changes never advance this view.
func (p *ephemeralMetadata) observeAccountTypes(a *Admission, order *raftcmdpb.Order) error {
	if p == nil || order.GetLedgerScoped() == nil {
		return nil
	}
	ls := order.GetLedgerScoped()
	if p.charts == nil {
		p.charts = make(map[string]*ephemeralMetadataChart)
	}
	chart := p.charts[ls.GetLedger()]
	if create := ls.GetCreateLedger(); create != nil {
		chart = &ephemeralMetadataChart{types: maps.Clone(create.GetAccountTypes())}
		if chart.types == nil {
			chart.types = make(map[string]*commonpb.AccountType)
		}
		p.charts[ls.GetLedger()] = chart
	} else if chart == nil {
		info, err := a.attrs.Ledger.Get(a.store, (domain.LedgerKey{Name: ls.GetLedger()}).Bytes())
		if err != nil {
			return err
		}
		chart = &ephemeralMetadataChart{types: make(map[string]*commonpb.AccountType)}
		if info != nil {
			maps.Copy(chart.types, info.GetAccountTypes())
		}
		p.charts[ls.GetLedger()] = chart
		chart.compiled = accounttype.CompileTypes(chart.types)
	}
	apply := ls.GetApply()
	changed := ls.GetCreateLedger() != nil
	if added := apply.GetAddAccountType(); added != nil {
		typ := added.GetAccountType()
		chart.types[typ.GetName()] = typ
		changed = true
	}
	if removed := apply.GetRemoveAccountType(); removed != nil {
		delete(chart.types, removed.GetName())
		changed = true
	}
	if changed {
		chart.compiled = accounttype.CompileTypes(chart.types)
	}

	return nil
}

func (p *ephemeralMetadata) tracks(key domain.AccountKey) bool {
	if p.accounts[key] != nil {
		return true
	}
	if _, pending := p.pending[key]; pending {
		return true
	}
	chart := p.charts[key.LedgerName]
	if chart == nil {
		panic("invariant: admission metadata prediction has no prepared account chart")
	}
	if accounttype.FindMatchingType(key.Account, p.future[key.LedgerName]) != nil {
		return true
	}
	for _, typ := range chart.compiled {
		if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			if _, matches := accounttype.MatchAddress(key.Account, typ.Segments); matches {
				return true
			}
		}
	}

	return false
}

func (p *ephemeralMetadata) trackAccount(key domain.AccountKey) {
	if p == nil || !p.tracks(key) {
		return
	}
	if p.pending == nil {
		p.pending = make(map[domain.AccountKey]map[domain.VolumeKey]struct{})
	}
	if _, seen := p.pending[key]; !seen {
		p.pending[key] = nil
	}
}

func (p *ephemeralMetadata) trackMetadata(key domain.MetadataKey) {
	p.trackAccount(key.AccountKey)
	if p == nil {
		return
	}
	if _, tracked := p.pending[key.AccountKey]; !tracked {
		return
	}
	if p.metadata == nil {
		p.metadata = make(map[domain.AccountKey]map[domain.MetadataKey]struct{})
	}
	if p.metadata[key.AccountKey] == nil {
		p.metadata[key.AccountKey] = make(map[domain.MetadataKey]struct{})
	}
	p.metadata[key.AccountKey][key] = struct{}{}
}

func (p *ephemeralMetadata) trackVolume(key domain.VolumeKey) {
	if p == nil || !p.tracks(key.AccountKey) {
		return
	}
	p.trackAccount(key.AccountKey)
	if p.pending[key.AccountKey] == nil {
		p.pending[key.AccountKey] = make(map[domain.VolumeKey]struct{})
	}
	p.pending[key.AccountKey][key] = struct{}{}
}

func (p *ephemeralMetadata) metadataCleared(key domain.AccountKey) bool {
	return p != nil && p.accounts[key] != nil && p.accounts[key].cleared
}

// invalidateMetadata finishes only touched candidate accounts. The baseline
// live-cell count accounts for untouched assets/colors without enumerating them.
// Per-cell state needs only a zero/nonzero flag, not a second balance overlay.
func (p *ephemeralMetadata) invalidateMetadata(a *Admission, effects *batchEffects) error {
	if p == nil {
		return nil
	}
	for key, volumes := range p.pending {
		account := p.accounts[key]
		if account == nil {
			row, err := a.attrs.AccountIncarnation.Get(a.store, key.Bytes())
			if err != nil {
				return err
			}
			account = &ephemeralMetadataAccount{live: row.GetLiveVolumeCount(), cells: make(map[domain.VolumeKey]bool)}
			if p.accounts == nil {
				p.accounts = make(map[domain.AccountKey]*ephemeralMetadataAccount)
			}
			p.accounts[key] = account
		}
		source := admissionValueSource{admission: a, ledgerName: key.LedgerName, effects: effects}
		var delta int64
		for volume := range volumes {
			before, known := account.cells[volume]
			if !known {
				balance, err := source.baseBalance(volume)
				if err != nil {
					return err
				}
				before = balance.Sign() != 0
			}
			balance, err := source.Balance(volume.Account, volume.Asset, volume.Color)
			if err != nil {
				return err
			}
			after := balance.Sign() != 0
			if !before && after {
				delta++
			}
			if before && !after {
				delta--
			}
			account.cells[volume] = after
		}
		// Reads can race with committed proposals. Clamp an inconsistent prediction;
		// the FSM's bound input checks remain authoritative for a stale snapshot.
		if delta < 0 {
			decrease := uint64(-delta)
			if decrease > account.live {
				account.live = 0
			} else {
				account.live -= decrease
			}
		} else {
			account.live += uint64(delta)
		}
		matched := accounttype.FindMatchingType(key.Account, p.charts[key.LedgerName].compiled)
		if matched == nil || matched.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL || account.live != 0 {
			continue
		}
		account.cleared = true
		// Index only candidate metadata so closure never scans unrelated writes.
		for metadata := range p.metadata[key] {
			delete(effects.metadataWrites, metadata)
		}
		delete(p.metadata, key)
	}
	clear(p.pending)

	return nil
}
