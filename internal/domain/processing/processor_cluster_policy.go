package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// processSetClusterPolicy applies a cluster-policy update after the idempotency
// gate. The revision is validated against the applied policy so a committed
// entry resolves identically on every node:
//
//   - higher revision: apply; the FSM records it in the audit chain;
//   - same revision, identical payload: idempotent no-op, unaudited;
//   - same revision, different payload: contract violation, rejected;
//   - lower revision: stale, rejected (a newer policy already won).
func applyClusterPolicy(newPolicy *commonpb.ClusterPolicy, scope Scope) domain.Describable {
	if newPolicy == nil {
		return &domain.ErrClusterPolicyInvalid{Detail: "missing policy"}
	}

	if newPolicy.GetRevision() == 0 {
		return &domain.ErrClusterPolicyInvalid{Detail: "revision must be at least 1"}
	}

	if newPolicy.GetQueryCheckpointLimit() < 1 {
		return &domain.ErrClusterPolicyInvalid{Detail: "query_checkpoint_limit must be at least 1"}
	}

	// The metadata ceilings gate business writes at admission AND inside apply
	// (Numscript-produced metadata), so a committed policy must always carry
	// usable numbers. A zero ceiling is the absence of configuration, never
	// "unlimited": committing it would silently disable the protection, so it is
	// refused here rather than repaired with a default — a node-local default
	// would also make apply node-dependent (invariant #2).
	if err := validateClusterPolicyMetadataLimits(newPolicy); err != nil {
		return err
	}
	current := scope.GetClusterPolicy()
	appliedRev := current.GetRevision()
	newRev := newPolicy.GetRevision()

	switch {
	case newRev > appliedRev:
		scope.SetClusterPolicy(newPolicy)

		return nil
	case newRev < appliedRev:
		return &domain.ErrStaleClusterPolicy{ProposedRevision: newRev, AppliedRevision: appliedRev}
	default:
		if current.EqualVT(newPolicy) {
			return nil
		}

		return &domain.ErrClusterPolicyRevisionConflict{Revision: newRev}
	}
}

// validateClusterPolicyMetadataLimits rejects a policy whose metadata ceilings
// are unusable. Each ceiling must be at least 1, and the ceilings must be
// mutually satisfiable: a per-value ceiling above the per-entity one — or a
// per-entity ceiling above the per-command one — is unreachable, so an operator
// raising it would observe no effect. Both checks are pure functions of the
// proposed policy, so every node reaches the same verdict for one committed
// entry.
func validateClusterPolicyMetadataLimits(policy *commonpb.ClusterPolicy) domain.Describable {
	if err := domain.MetadataLimitsFromPolicy(policy).Validate(); err != nil {
		return &domain.ErrClusterPolicyInvalid{Detail: err.Error()}
	}

	return nil
}

// ProcessClusterPolicy applies a cluster policy without allocating business logs.
func (p *RequestProcessor) ProcessClusterPolicy(proposal *raftcmdpb.SetClusterPolicyProposal, factory ScopeFactory) domain.Describable {
	policy := proposal.GetPolicy()
	scope, err := factory.NewScope(nil)
	if err != nil {
		return &domain.ErrInvalidExecutionPlan{Reason_: err.Error()}
	}

	return applyClusterPolicy(policy, scope)
}

func (p *RequestProcessor) ProcessCapabilityTransition(transition *commonpb.CapabilityActivation, factory ScopeFactory) domain.Describable {
	if transition == nil || transition.GetId() == 0 {
		return &domain.ErrClusterPolicyInvalid{Detail: "capability transition requires a non-zero id"}
	}
	if !transition.GetActive() {
		return &domain.ErrClusterPolicyInvalid{Detail: "capability transition must activate"}
	}
	scope, err := factory.NewScope(nil)
	if err != nil {
		return &domain.ErrInvalidExecutionPlan{Reason_: err.Error()}
	}
	desired := scope.GetCapabilityState().CloneVT()
	for _, current := range desired.GetActivations() {
		if current.GetId() != transition.GetId() {
			continue
		}
		if current.GetActive() {
			return nil
		}
		current.Active = true
		scope.SetCapabilityState(desired)

		return nil
	}
	desired.Activations = append(desired.Activations, &commonpb.CapabilityActivation{Id: transition.GetId(), Active: true})
	scope.SetCapabilityState(desired)

	return nil
}
