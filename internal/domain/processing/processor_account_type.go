package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// processAddAccountType adds a new account type to a ledger.
func processAddAccountType(ledger string, order *raftcmdpb.AddAccountTypeOrder, ctx *Context) (*commonpb.LedgerLogPayload, domain.Describable) {
	info, loadErr := loadLedger(ctx.Scope, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	at := order.GetAccountType()
	if err := accounttype.ValidateAddition(info.GetAccountTypes(), at); err != nil {
		return nil, err
	}
	if info.AccountTypes == nil {
		info.AccountTypes = make(map[string]*commonpb.AccountType)
	}

	info.AccountTypes[at.GetName()] = at
	ctx.Scope.Ledgers().Put(domain.LedgerKey{Name: ledger}, info)
	invalidateCompiledTypes(ctx.CompiledTypes, ledger)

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
	info, loadErr := loadLedger(ctx.Scope, ledger)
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

	if _, exists := info.GetAccountTypes()[order.GetName()]; !exists {
		return nil, &domain.ErrAccountTypeNotFound{Name: order.GetName()}
	}

	delete(info.GetAccountTypes(), order.GetName())
	ctx.Scope.Ledgers().Put(domain.LedgerKey{Name: ledger}, info)
	invalidateCompiledTypes(ctx.CompiledTypes, ledger)

	return &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RemovedAccountType{
			RemovedAccountType: &commonpb.RemovedAccountTypeLog{
				Name: order.GetName(),
			},
		},
	}, nil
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
