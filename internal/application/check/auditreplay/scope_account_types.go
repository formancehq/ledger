package auditreplay

import (
	"fmt"
	"iter"

	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type auditAccountTypeUpdate struct {
	Ledger, Name string
	Definition   *commonpb.AccountType // nil removes the row
}

// auditReplayAccountTypes supplies the committed scratch policy. Staged
// writes must use the replay batch, not the live store.
type auditReplayAccountTypes interface {
	processing.AuditAccountTypeView
	StageAccountTypes(*dal.WriteSession, iter.Seq[auditAccountTypeUpdate]) error
}

func (s *auditReplayScope) AuditAccountTypes() processing.AuditAccountTypeView {
	if s.accountTypes == nil {
		return nil
	}

	return s
}

func (s *auditReplayScope) LedgerAccountTypeExists(ledger, name string) (bool, error) {
	if definition, changed := s.accountTypeChanges[ledger][name]; changed {
		return definition != nil, nil
	}

	return s.accountTypes.LedgerAccountTypeExists(ledger, name)
}

func (s *auditReplayScope) VisitLedgerAccountTypes(ledger string, visit func(string, commonpb.AccountTypeReader) bool) error {
	changes := s.accountTypeChanges[ledger]
	finished := false
	if err := s.accountTypes.VisitLedgerAccountTypes(ledger, func(name string, definition commonpb.AccountTypeReader) bool {
		if _, changed := changes[name]; changed {
			return true
		}
		finished = !visit(name, definition)

		return !finished
	}); err != nil {
		return err
	}
	if !finished {
		for name, definition := range changes {
			if definition != nil && !visit(name, definition.AsReader()) {
				break
			}
		}
	}

	return nil
}

func (s *auditReplayScope) absorbAccountTypes(log *commonpb.Log) {
	if s.accountTypes == nil {
		return
	}
	payload := log.GetPayload()
	if created := payload.GetCreateLedger(); created != nil {
		for name, definition := range created.GetAccountTypes() {
			s.recordAccountType(created.GetName(), name, definition)
		}

		return
	}
	apply := payload.GetApply()
	kind := apply.GetLog().GetData()
	if added := kind.GetAddedAccountType(); added != nil {
		definition := added.GetAccountType()
		s.recordAccountType(apply.GetLedgerName(), definition.GetName(), definition)
	} else if removed := kind.GetRemovedAccountType(); removed != nil {
		s.recordAccountType(apply.GetLedgerName(), removed.GetName(), nil)
	}
}

func (s *auditReplayScope) recordAccountType(ledger, name string, definition *commonpb.AccountType) {
	if s.accountTypeChanges == nil {
		s.accountTypeChanges = make(map[string]map[string]*commonpb.AccountType)
	}
	if s.accountTypeChanges[ledger] == nil {
		s.accountTypeChanges[ledger] = make(map[string]*commonpb.AccountType)
	}
	s.accountTypeChanges[ledger][name] = definition
}

func (s *auditReplayScope) stageAccountTypes(batch *dal.WriteSession) error {
	if len(s.accountTypeChanges) == 0 {
		return nil
	}
	err := s.accountTypes.StageAccountTypes(batch, func(yield func(auditAccountTypeUpdate) bool) {
		for ledger, definitions := range s.accountTypeChanges {
			for name, definition := range definitions {
				if !yield(auditAccountTypeUpdate{Ledger: ledger, Name: name, Definition: definition}) {
					return
				}
			}
		}
	})
	if err != nil {
		return fmt.Errorf("staging audit replay account types: %w", err)
	}

	return nil
}
