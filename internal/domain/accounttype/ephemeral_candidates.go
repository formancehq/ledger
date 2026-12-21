package accounttype

import (
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// CollectEphemeralCandidates retains every proposed EPHEMERAL pattern by ledger.
// This is a conservative selection for tracking earlier writes, not the chart
// that decides persistence. Callers advance their own chart on successful orders.
func CollectEphemeralCandidates(orders []*raftcmdpb.Order) map[string][]CompiledType {
	var candidates map[string][]CompiledType
	for _, order := range orders {
		candidates = AppendEphemeralCandidates(candidates, order)
	}

	return candidates
}

// AppendEphemeralCandidates supports callers decoding audit orders one at a time.
// Attempted additions are included even when skippable; removed/re-added names
// retain all their patterns. Proposals without candidates need no map allocation.
func AppendEphemeralCandidates(candidates map[string][]CompiledType, order *raftcmdpb.Order) map[string][]CompiledType {
	ls := order.GetLedgerScoped()
	add := func(typ *commonpb.AccountType) {
		if typ.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			return
		}
		if candidates == nil {
			candidates = make(map[string][]CompiledType)
		}
		candidates[ls.GetLedger()] = append(candidates[ls.GetLedger()], CompileTypes(map[string]*commonpb.AccountType{typ.GetName(): typ})...)
	}
	for _, typ := range ls.GetCreateLedger().GetAccountTypes() {
		add(typ)
	}
	add(ls.GetApply().GetAddAccountType().GetAccountType())

	return candidates
}

// AppendEphemeralTypes selects every EPHEMERAL pattern from a compiled chart,
// including patterns shadowed by a more-specific NORMAL or TRANSIENT type.
// This selects tracking candidates; it does not resolve effective persistence.
func AppendEphemeralTypes(candidates, chart []CompiledType) []CompiledType {
	for _, typ := range chart {
		if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			candidates = append(candidates, typ)
		}
	}

	return candidates
}

// IsEphemeralCandidate considers both the current chart and conservative
// proposed EPHEMERAL patterns. A matching override does not hide a fallback.
// Callers own chart advancement and retention of already selected accounts.
func IsEphemeralCandidate(address string, chart, proposed []CompiledType) bool {
	if FindMatchingType(address, proposed) != nil {
		return true
	}
	for _, typ := range chart {
		if typ.Original.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			continue
		}
		if _, matches := MatchAddress(address, typ.Segments); matches {
			return true
		}
	}

	return false
}
