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
