package admission

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// systemPreparation projects changes over the durable snapshot only for
// replicated state that these orders read. The FSM owns all verdicts.
type systemPreparation struct {
	checkpoints        map[uint64]struct{}
	signingKeys        map[string]query.SigningKeyEntry
	pendingRevocations []string
}

func (s *systemPreparation) prepare(view *preparationView, order *raftcmdpb.Order, budget *domain.PreparationReadBudget) error {
	switch order.GetSystemScoped().GetPayload().(type) {
	case *raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint, *raftcmdpb.SystemScopedOrder_DeleteQueryCheckpoint,
		*raftcmdpb.SystemScopedOrder_RegisterSigningKey, *raftcmdpb.SystemScopedOrder_RevokeSigningKey:
	default:
		return nil
	}

	journal := budget.NewJournal()
	failure, err := s.observe(view, order.GetSystemScoped(), &journal)
	if err != nil {
		return preparationReadFailure(err)
	}
	switch failure.(type) {
	case nil, *domain.ErrCheckpointLimitReached, *domain.ErrCheckpointNotFound, *domain.ErrSigningKeyAlreadyExists:
		// Business refusals still reach apply after its idempotency lookup.
	default:
		return failure
	}
	if len(journal.Reads()) > 0 {
		recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)
	}

	return nil
}

func (s *systemPreparation) observe(view *preparationView, order *raftcmdpb.SystemScopedOrder, journal *domain.PreparationReadJournal) (domain.Describable, error) {
	switch op := order.GetPayload().(type) {
	case *raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint:
		handle, err := view.snapshot()
		if err != nil {
			return nil, err
		}
		policy, err := query.ReadClusterPolicy(handle)
		if err != nil {
			return nil, err
		}
		limit := policy.GetQueryCheckpointLimit()
		var count uint64
		if limit != 0 {
			if err := s.loadCheckpoints(view); err != nil {
				return nil, err
			}
			count = uint64(len(s.checkpoints))
		}

		// The create trigger is always last. Its ID and sequence are assigned
		// by apply and no later order can depend on them here.
		return domain.CheckCheckpointCapacity(journal, limit, count), nil

	case *raftcmdpb.SystemScopedOrder_DeleteQueryCheckpoint:
		if err := s.loadCheckpoints(view); err != nil {
			return nil, err
		}
		id := op.DeleteQueryCheckpoint.GetCheckpointId()
		_, present := s.checkpoints[id]
		failure := domain.CheckCheckpointDeletion(journal, id, present)
		if failure == nil {
			delete(s.checkpoints, id)
		}

		return failure, nil

	case *raftcmdpb.SystemScopedOrder_RegisterSigningKey:
		if err := s.loadSigningKeys(view); err != nil {
			return nil, err
		}
		registration := op.RegisterSigningKey
		id := registration.GetKeyId()
		_, present := s.signingKeys[id]
		failure := domain.CheckSigningKeyRegistration(journal, id, present)
		if failure == nil {
			s.signingKeys[id] = query.SigningKeyEntry{ParentKeyID: registration.GetParentKeyId()}
		}

		return failure, nil

	case *raftcmdpb.SystemScopedOrder_RevokeSigningKey:
		id := op.RevokeSigningKey.GetKeyId()
		if !op.RevokeSigningKey.GetCascade() {
			if s.signingKeys == nil {
				s.pendingRevocations = append(s.pendingRevocations, id)
			} else {
				delete(s.signingKeys, id)
			}

			return nil, nil
		}

		if err := s.loadSigningKeys(view); err != nil {
			return nil, err
		}
		descendants := processing.SigningKeyDescendants(id, s.signingKeyChildren)
		if failure := domain.ObserveSigningKeyCascade(journal, id, descendants); failure != nil {
			return failure, nil
		}
		for _, child := range descendants {
			delete(s.signingKeys, child)
		}
		delete(s.signingKeys, id)

		return nil, nil
	}

	return nil, nil
}

func (s *systemPreparation) loadCheckpoints(view *preparationView) error {
	if s.checkpoints != nil {
		return nil
	}
	handle, err := view.snapshot()
	if err != nil {
		return err
	}

	s.checkpoints, err = query.ReadLiveQueryCheckpointIDs(handle)

	return err
}

func (s *systemPreparation) loadSigningKeys(view *preparationView) error {
	if s.signingKeys != nil {
		return nil
	}
	handle, err := view.snapshot()
	if err != nil {
		return err
	}

	// Recovery uses this same decoder and excludes undecodable rows.
	s.signingKeys, _, err = query.ReadSigningKeys(handle)
	if err != nil {
		return err
	}
	for _, id := range s.pendingRevocations {
		delete(s.signingKeys, id)
	}
	s.pendingRevocations = nil

	return nil
}

func (s *systemPreparation) signingKeyChildren(parent string) []string {
	var children []string
	for id, entry := range s.signingKeys {
		if entry.ParentKeyID == parent {
			children = append(children, id)
		}
	}
	slices.Sort(children)

	return children
}
