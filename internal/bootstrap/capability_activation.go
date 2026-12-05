package bootstrap

import (
	"context"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/pkg/reconciler"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type capabilityActivationReconciler struct {
	*reconciler.Reconciler
}

func activateReadyCapabilities(ctx context.Context, admit func(context.Context, *commonpb.CapabilityActivation) (*domain.ApplyResult, error), store *dal.Store, isLeader func() bool, members func() []capabilities.Member, supported []capabilities.CapabilityID) error {
	if !isLeader() {
		return nil
	}
	policy, err := query.ReadClusterPolicy(store)
	if err != nil {
		return fmt.Errorf("reading committed policy for capability activation: %w", err)
	}
	states := make(map[uint32]bool)
	for _, activation := range policy.GetCapabilityActivations() {
		states[activation.GetId()] = activation.GetActive()
	}
	ready, err := capabilities.Ready(supported, members())
	if err != nil {
		return err
	}
	for _, id := range ready {
		if !states[uint32(id)] {
			// TODO(next RC): Reassess the legacy-state prerequisite after proving
			// every supported upgrade source has a committed config to import.
			if id == capabilities.UnifiedClusterConfig {
				if policy.GetRevision() == 0 {
					continue
				}
				legacy, err := query.ReadClusterState(store)
				if err != nil {
					return fmt.Errorf("reading legacy cluster config before activation: %w", err)
				}
				if legacy == nil || legacy.GetConfig() == nil {
					continue
				}
			}
			if _, err := admit(ctx, &commonpb.CapabilityActivation{Id: uint32(id), Active: true}); err != nil {
				return err
			}
		}
	}

	return nil
}
