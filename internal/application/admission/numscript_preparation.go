package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// resolveNumscriptReference supplies the admission view to the shared resolver.
func (v *preparationView) resolveNumscriptReference(overlay *numscriptLibraryOverlay, ledgerName string, name, version string, journal *domain.PreparationReadJournal) (string, string, error) {
	info, failure, readErr := numscript.ResolveReference(ledgerName, name, version, journal,
		func(key domain.NumscriptVersionKey) (string, error) {
			return v.latestNumscriptVersion(overlay, key)
		},
		func(key domain.NumscriptEntryKey) (commonpb.NumscriptInfoReader, error) {
			if content, ok := overlay.numscriptEntries[key]; ok {
				return (&commonpb.NumscriptInfo{Content: content, Version: key.Version}).AsReader(), nil
			}

			snapshot, err := v.snapshot()
			if err != nil {
				return nil, err
			}
			attrs := v.admission.attrs
			info, err := query.ReadNumscript(attrs.NumscriptVersion, attrs.NumscriptContent, snapshot, key.LedgerName, key.Name, key.Version)

			return info.AsReader(), err
		})
	if failure != nil {
		return "", "", failure
	}
	if readErr != nil {
		return "", "", readErr
	}

	return info.GetContent(), info.GetVersion(), nil
}

func (v *preparationView) latestNumscriptVersion(overlay *numscriptLibraryOverlay, key domain.NumscriptVersionKey) (string, error) {
	version, _ := overlay.numscriptLatest[key]
	snapshot, err := v.snapshot()
	if err != nil {
		return "", err
	}
	persisted, err := query.ReadNumscriptLatestVersion(v.admission.attrs.NumscriptVersion, snapshot, key.LedgerName, key.Name)
	if err != nil {
		return "", err
	}
	if numscript.GreaterVersion(persisted, version) {
		return persisted, nil
	}

	return version, nil
}

func (v *preparationView) prepareNumscriptSave(order *raftcmdpb.Order, overlay *numscriptLibraryOverlay, budget *domain.PreparationReadBudget) error {
	ledger := order.GetLedgerScoped()
	save := ledger.GetSaveNumscript()
	key := domain.NumscriptEntryKey{LedgerName: ledger.GetLedger(), Name: save.GetName(), Version: save.GetVersion()}
	journal := budget.NewJournal()
	exists, _, failure, err := numscript.ReadSaveInputs(&journal, key,
		func(key domain.NumscriptEntryKey) (bool, error) {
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
			return v.latestNumscriptVersion(overlay, key)
		})
	if err != nil {
		return preparationReadFailure(err)
	}
	if failure != nil {
		return failure
	}
	recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)
	if !exists {
		overlay.recordNumscriptSave(key.LedgerName, key.Name, key.Version, save.GetContent())
	}

	return nil
}
