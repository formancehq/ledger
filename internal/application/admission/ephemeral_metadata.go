package admission

import (
	"errors"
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
}

type ephemeralMetadataChart struct {
	types      map[string]*commonpb.AccountType
	compiled   []accounttype.CompiledType
	candidates []accounttype.CompiledType
}

type ephemeralMetadataAccount struct {
	live    uint64
	cells   map[domain.VolumeKey]bool
	cleared bool
}

func newEphemeralMetadata(orders []*raftcmdpb.Order) *ephemeralMetadata {
	return &ephemeralMetadata{future: accounttype.CollectEphemeralCandidates(orders)}
}

// observeAccountTypes runs before a successful order's effects are recorded.
// This keeps classification aligned with that order, including NORMAL overrides
// of an EPHEMERAL fallback. Skipped type changes never advance this view.
func (p *ephemeralMetadata) observeAccountTypes(a *Admission, order *raftcmdpb.Order) error {
	if p == nil || order.GetLedgerScoped() == nil {
		return nil
	}
	ls := order.GetLedgerScoped()
	chart, err := p.chart(a, order)
	if err != nil {
		return err
	}
	apply := ls.GetApply()
	changed := ls.GetCreateLedger() != nil
	if added := apply.GetAddAccountType(); added != nil {
		typ := added.GetAccountType()
		if accounttype.ValidateAddition(chart.types, typ) != nil {
			return nil
		}
		chart.types[typ.GetName()] = typ
		changed = true
	}
	if removed := apply.GetRemoveAccountType(); removed != nil {
		delete(chart.types, removed.GetName())
		changed = true
	}
	if changed {
		p.compileChart(ls.GetLedger(), chart)
	}

	return nil
}

// chart prepares the order-visible chart before skip prediction or observation.
func (p *ephemeralMetadata) chart(a *Admission, order *raftcmdpb.Order) (*ephemeralMetadataChart, error) {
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
		info, err := a.builder.ReadLedger(ls.GetLedger())
		if err != nil {
			return nil, err
		}
		chart = &ephemeralMetadataChart{types: make(map[string]*commonpb.AccountType)}
		if info != nil {
			info.GetAccountTypes().Range(func(name string, typ commonpb.AccountTypeReader) bool {
				chart.types[name] = typ.Mutate()

				return true
			})
		}
		p.charts[ls.GetLedger()] = chart
		p.compileChart(ls.GetLedger(), chart)
	}

	return chart, nil
}

// compileChart retains only candidate patterns on the ordinary-account path.
// A NORMAL-only chart needs no parsed types for lifecycle prediction. Future
// candidates still require the complete chart to resolve NORMAL overrides.
func (p *ephemeralMetadata) compileChart(ledger string, chart *ephemeralMetadataChart) {
	chart.candidates = p.future[ledger]
	hasEphemeral := len(chart.candidates) != 0 || len(p.accounts) != 0 || len(p.pending) != 0
	for _, typ := range chart.types {
		hasEphemeral = hasEphemeral || typ.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL
	}
	if !hasEphemeral {
		chart.compiled = nil

		return
	}
	chart.compiled = accounttype.CompileTypes(chart.types)
	for _, typ := range chart.compiled {
		if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			chart.candidates = append(chart.candidates, typ)
		}
	}
}

func (p *ephemeralMetadata) tracks(key domain.AccountKey) bool {
	chart := p.charts[key.LedgerName]
	if chart == nil {
		panic("invariant: admission metadata prediction has no prepared account chart")
	}
	// Ordinary addresses never acquire liveness state, even in a chart
	// containing unrelated ephemeral patterns.
	if accounttype.FindMatchingType(key.Account, chart.candidates) != nil {
		return true
	}
	// A removed pattern must not discard an earlier candidate's state.
	if len(p.accounts) == 0 && len(p.pending) == 0 {
		return false
	}
	_, pending := p.pending[key]

	return p.accounts[key] != nil || pending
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

func (p *ephemeralMetadata) trackVolume(key domain.VolumeKey) {
	if p == nil || !p.tracks(key.AccountKey) {
		return
	}
	if p.pending == nil {
		p.pending = make(map[domain.AccountKey]map[domain.VolumeKey]struct{})
	}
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
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, p.charts[key.LedgerName].compiled); matched != nil {
			persistence = matched.GetPersistence()
		}
		live, closes, err := accounttype.ResolveOrderBoundary(account.live, delta, persistence)
		// Reads can race with committed proposals. Preserve the existing
		// speculative underflow clamp; apply rejects the same inconsistency.
		if err != nil && !errors.Is(err, accounttype.ErrLiveCellCountUnderflow) {
			return err
		}
		account.live = live
		if !closes {
			continue
		}
		account.cleared = true
		delete(effects.metadataWrites, key)
	}
	clear(p.pending)

	return nil
}
