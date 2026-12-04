package processing

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// processAddAccountType adds a new account type to a ledger.
func processAddAccountType(ledger string, order *raftcmdpb.AddAccountTypeOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	info, loadErr := loadLedgerReader(ctx.Scope, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	at := order.GetAccountType()
	if len(at.GetName()) > domain.MaxAccountTypeNameLength {
		return nil, domain.ErrAccountTypeNameTooLong
	}
	if len(at.GetPattern()) > domain.MaxAccountTypePatternLength {
		return nil, domain.ErrAccountTypePatternTooLong
	}
	if at == nil || at.GetName() == "" {
		return nil, &domain.ErrInvalidPattern{Pattern: "", Details: "account type name is required"}
	}

	newSegments, err := accounttype.ParsePattern(at.GetPattern())
	if err != nil {
		return nil, &domain.ErrInvalidPattern{Pattern: at.GetPattern(), Details: err.Error()}
	}

	if err := accounttype.ValidateSegmentTypes(newSegments, at.GetSegmentTypes()); err != nil {
		return nil, &domain.ErrInvalidPattern{Pattern: at.GetPattern(), Details: err.Error()}
	}

	exists, typeErr := lookupLedgerAccountType(ctx, ledger, info, at.GetName())
	if typeErr != nil {
		return nil, typeErr
	}
	if exists {
		return nil, &domain.ErrAccountTypeAlreadyExists{Name: at.GetName()}
	}

	// Check for conflicts with existing account types. Iterate names in sorted
	// order so the selected conflict (surfaced in the chain-bound
	// ErrAccountTypeConflict → AuditFailure) is identical on every replica —
	// a raw map range could pick a different conflicting type per node
	// (invariant #2). See EN-1521.
	var conflict *domain.ErrAccountTypeConflict
	check := func(existingName string, existing commonpb.AccountTypeReader) bool {
		if existing == nil {
			return true
		}
		existingSegments, parseErr := accounttype.ParsePattern(existing.GetPattern())
		if parseErr != nil {
			return true
		}
		if accounttype.PatternsConflict(newSegments, existingSegments) &&
			(conflict == nil || existingName < conflict.ExistingName) {
			conflict = &domain.ErrAccountTypeConflict{
				NewPattern:      at.GetPattern(),
				ExistingName:    existingName,
				ExistingPattern: existing.GetPattern(),
			}
		}

		return true
	}
	types := info.GetAccountTypes()
	switch {
	case ctx.accountTypes != nil:
		if err := ctx.accountTypes.VisitLedgerAccountTypes(ledger, check); err != nil {
			return nil, domain.StoreFailure("checking account type conflicts", err)
		}
	case types != nil && ctx.auditReplay:
		// Choose the same lowest-name conflict without sorting or retaining
		// the names of all existing types.
		types.Range(check)
	case types != nil:
		var names []string
		types.Range(func(name string, _ commonpb.AccountTypeReader) bool {
			names = append(names, name)

			return true
		})
		slices.Sort(names)
		for _, existingName := range names {
			existing, _ := types.Get(existingName)
			check(existingName, existing)
			if conflict != nil {
				break
			}
		}
	}
	if conflict != nil {
		return nil, conflict
	}

	if ctx.accountTypes == nil {
		mutable := info.Mutate()
		if mutable.AccountTypes == nil {
			mutable.AccountTypes = make(map[string]*commonpb.AccountType)
		}
		mutable.AccountTypes[at.GetName()] = at
		ctx.Scope.Ledgers().Put(domain.LedgerKey{Name: ledger}, mutable)
		invalidateCompiledTypes(ctx.CompiledTypes, ledger)
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_AddedAccountType{
			AddedAccountType: &commonpb.AddedAccountTypeLog{
				AccountType: at,
			},
		},
	}, nil
}

// processRemoveAccountType removes an account type from a ledger.
func processRemoveAccountType(ledger string, order *raftcmdpb.RemoveAccountTypeOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	info, loadErr := loadLedgerReader(ctx.Scope, ledger)
	if loadErr != nil {
		return nil, loadErr
	}
	if len(order.GetName()) > domain.MaxAccountTypeNameLength {
		return nil, domain.ErrAccountTypeNameTooLong
	}

	// An empty name is not a valid account type (processAddAccountType
	// rejects it symmetrically), so a RemoveAccountType targeting "" is a
	// validation error, NOT a legitimate ACCOUNT_TYPE_NOT_FOUND outcome.
	// Rejecting it here as a non-skippable validation failure prevents a
	// degenerate OrderSkippedLog with context.name="" from ever being
	// produced (INVALID_PATTERN is not in any skippable whitelist), which
	// the checker would otherwise misclassify.
	if order.GetName() == "" {
		return nil, &domain.ErrInvalidPattern{Pattern: "", Details: "account type name is required"}
	}

	exists, typeErr := lookupLedgerAccountType(ctx, ledger, info, order.GetName())
	if typeErr != nil {
		return nil, typeErr
	}
	if !exists {
		return nil, &domain.ErrAccountTypeNotFound{Name: order.GetName()}
	}

	if ctx.accountTypes == nil {
		mutable := info.Mutate()
		delete(mutable.GetAccountTypes(), order.GetName())
		ctx.Scope.Ledgers().Put(domain.LedgerKey{Name: ledger}, mutable)
		invalidateCompiledTypes(ctx.CompiledTypes, ledger)
	}

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RemovedAccountType{
			RemovedAccountType: &commonpb.RemovedAccountTypeLog{
				Name: order.GetName(),
			},
		},
	}, nil
}

func lookupLedgerAccountType(ctx *Context, ledger string, info commonpb.LedgerInfoReader, name string) (bool, domain.Describable) {
	if ctx.accountTypes != nil {
		found, err := ctx.accountTypes.LedgerAccountTypeExists(ledger, name)
		if err != nil {
			return false, domain.StoreFailure("loading account type", err)
		}

		return found, nil
	}
	if info.GetAccountTypes() == nil {
		return false, nil
	}
	_, found := info.GetAccountTypes().Get(name)

	return found, nil
}

// validatePostingsAgainstAccountTypes validates postings against account types.
// Uses longest-match (highest specificity) to find the best matching type.
// When an address doesn't match any type, defaultMode controls the behavior:
// STRICT rejects the transaction, AUDIT silently allows it.
func validatePostingsAgainstAccountTypes(
	postings []*commonpb.Posting,
	compiled []accounttype.CompiledType,
	defaultMode commonpb.ChartEnforcementMode,
) domain.SerializableError {
	if len(compiled) == 0 {
		return nil
	}

	seen := make(map[string]struct{})
	addresses := make([]string, 0, len(postings)*2)
	for _, posting := range postings {
		addresses = append(addresses, posting.GetSource(), posting.GetDestination())
	}

	for _, address := range addresses {
		if address == "world" {
			continue
		}
		if _, ok := seen[address]; ok {
			continue
		}
		seen[address] = struct{}{}

		if accounttype.FindMatchingType(address, compiled) == nil {
			if defaultMode == commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT {
				return &domain.ErrAccountNotMatchingType{Address: address}
			}

			continue
		}
	}

	return nil
}

// validateAccountAgainstAccountTypes validates a single account address.
// When the address doesn't match any type, defaultMode controls the behavior.
func validateAccountAgainstAccountTypes(
	address string,
	compiled []accounttype.CompiledType,
	defaultMode commonpb.ChartEnforcementMode,
) domain.SerializableError {
	if len(compiled) == 0 || address == "world" {
		return nil
	}

	if accounttype.FindMatchingType(address, compiled) == nil {
		if defaultMode == commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT {
			return &domain.ErrAccountNotMatchingType{Address: address}
		}
	}

	return nil
}

// validateProposalPostingsAgainstAccountTypes keeps the live compiled cache,
// while the isolated checker needs only one compiled rule at a time.
func validateProposalPostingsAgainstAccountTypes(ctx *Context, ledger string, info commonpb.LedgerInfoReader, postings []*commonpb.Posting) domain.Describable {
	if info == nil {
		return nil
	}
	if !ctx.auditReplay {
		return validatePostingsAgainstAccountTypes(postings, compiledTypesFor(ctx.CompiledTypes, ledger, info), info.GetDefaultEnforcementMode())
	}
	if info.GetDefaultEnforcementMode() != commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT {
		return nil
	}
	addresses := make([]string, 0, len(postings)*2)
	for _, posting := range postings {
		addresses = append(addresses, posting.GetSource(), posting.GetDestination())
	}

	return validateAddressesWithTypeReader(ctx, ledger, addresses, info.GetAccountTypes())
}

func validateProposalAccountAgainstAccountTypes(ctx *Context, ledger string, info commonpb.LedgerInfoReader, address string) domain.Describable {
	if info == nil {
		return nil
	}
	if !ctx.auditReplay {
		return validateAccountAgainstAccountTypes(address, compiledTypesFor(ctx.CompiledTypes, ledger, info), info.GetDefaultEnforcementMode())
	}
	if info.GetDefaultEnforcementMode() != commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT {
		return nil
	}

	return validateAddressesWithTypeReader(ctx, ledger, []string{address}, info.GetAccountTypes())
}

func validateAddressesWithTypeReader(ctx *Context, ledger string, addresses []string, definitions commonpb.LedgerInfo_AccountTypesMapReader) domain.Describable {
	if ctx.accountTypes == nil && (definitions == nil || definitions.Len() == 0) {
		return nil
	}
	matched := make(map[string]bool)
	for _, address := range addresses {
		if address != "world" {
			matched[address] = false
		}
	}
	remaining := len(matched)
	if remaining == 0 {
		return nil
	}
	anyValid := false
	visit := func(_ string, def commonpb.AccountTypeReader) bool {
		if def == nil {
			return true
		}
		rule, valid := accounttype.CompileType(def)
		if !valid {
			return true
		}
		anyValid = true
		for address, found := range matched {
			if !found {
				if _, hit := accounttype.MatchAddress(address, rule.Segments); hit {
					matched[address] = true
					remaining--
				}
			}
		}

		return remaining != 0
	}
	if ctx.accountTypes != nil {
		if err := ctx.accountTypes.VisitLedgerAccountTypes(ledger, visit); err != nil {
			return domain.StoreFailure("matching replay account types", err)
		}
	} else {
		definitions.Range(visit)
	}
	if anyValid && remaining != 0 {
		// Preserve the original first failure in proposal address order.
		for _, address := range addresses {
			if address != "world" && !matched[address] {
				return &domain.ErrAccountNotMatchingType{Address: address}
			}
		}
	}

	return nil
}

// processUpdateDefaultEnforcementMode updates the ledger's default enforcement mode.
func processUpdateDefaultEnforcementMode(ledger string, order *raftcmdpb.UpdateDefaultEnforcementModeOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	info, loadErr := loadLedger(ctx.Scope, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	info.DefaultEnforcementMode = order.GetEnforcementMode()
	ctx.Scope.Ledgers().Put(domain.LedgerKey{Name: ledger}, info)

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_UpdatedDefaultEnforcementMode{
			UpdatedDefaultEnforcementMode: &commonpb.UpdatedDefaultEnforcementModeLog{
				EnforcementMode: order.GetEnforcementMode(),
			},
		},
	}, nil
}
