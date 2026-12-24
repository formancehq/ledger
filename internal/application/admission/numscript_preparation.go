package admission

import (
	"errors"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// resolveNumscriptReference supplies the admission view to the shared resolver.
func (v *preparationView) resolveNumscriptReference(overlay *numscriptLibraryOverlay, ledgerName string, name, version string, journal *domain.PreparationReadJournal, needs *plan.Coverage) (string, error) {
	info, failure, readErr := numscript.ResolveReference(ledgerName, name, version, journal,
		func(key domain.NumscriptVersionKey) (string, error) {
			needs.Add(dal.SubAttrNumscriptVersion, key.Bytes())

			return v.latestNumscriptVersion(overlay, key)
		},
		func(key domain.NumscriptEntryKey) (commonpb.NumscriptInfoReader, error) {
			needs.Add(dal.SubAttrNumscriptContent, key.Bytes())
			if content, ok := overlay.numscriptEntries[key]; ok {
				return (&commonpb.NumscriptInfo{Content: content, Version: key.Version}).AsReader(), nil
			}

			snapshot, err := v.snapshot()
			if err != nil {
				return nil, err
			}
			info, err := v.admission.attrs.NumscriptContent.Get(snapshot, key.Bytes())

			return info.AsReader(), err
		})
	if failure != nil {
		return "", failure
	}
	if readErr != nil {
		return "", preparationReadFailure(readErr)
	}

	return info.GetContent(), nil
}

func (v *preparationView) latestNumscriptVersion(overlay *numscriptLibraryOverlay, key domain.NumscriptVersionKey) (string, error) {
	if version, ok := overlay.numscriptLatest[key]; ok {
		return version, nil
	}

	snapshot, err := v.snapshot()
	if err != nil {
		return "", err
	}

	persisted, err := query.ReadNumscriptLatestVersion(v.admission.attrs.NumscriptVersion, snapshot, key.LedgerName, key.Name)
	if err != nil {
		return "", err
	}
	if numscript.GreaterVersion(persisted, "") {
		return persisted, nil
	}

	return "", nil
}

func (v *preparationView) prepareNumscriptSave(order *raftcmdpb.Order, overlay *numscriptLibraryOverlay, budget *domain.PreparationReadBudget, needs *plan.Coverage) error {
	ledger := order.GetLedgerScoped()
	save := ledger.GetSaveNumscript()
	journal := continueOrderJournal(budget, order)
	effect, failure, err := numscript.DecideSave(ledger.GetLedger(), save.AsReader(), &journal,
		func(key domain.NumscriptEntryKey) (bool, error) {
			needs.Add(dal.SubAttrNumscriptContent, key.Bytes())
			if _, found := overlay.numscriptEntries[key]; found {
				return true, nil
			}
			snapshot, err := v.snapshot()
			if err != nil {
				return false, err
			}
			content, err := v.admission.attrs.NumscriptContent.Get(snapshot, key.Bytes())

			return content != nil, err
		},
		func(key domain.NumscriptVersionKey) (string, error) {
			needs.Add(dal.SubAttrNumscriptVersion, key.Bytes())

			return v.latestNumscriptVersion(overlay, key)
		})
	if err != nil {
		return preparationReadFailure(err)
	}
	if _, duplicate := errors.AsType[*domain.ErrNumscriptVersionAlreadyExists](failure); duplicate {
		// If the slot becomes absent before apply, the FSM can read the
		// bounded alternative pointer and write both keys. The slot is
		// already covered by its read. Save has no write-only keys.
		pointer := domain.NumscriptVersionKey{LedgerName: ledger.GetLedger(), Name: save.GetName()}
		needs.Add(dal.SubAttrNumscriptVersion, pointer.Bytes())
	} else if failure != nil {
		return failure
	} else {
		overlay.recordNumscriptSave(effect)
	}
	recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)

	return nil
}
