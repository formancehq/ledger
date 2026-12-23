package numscript

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
)

// ReadSaveInputs checks the version slot before reading the latest pointer.
// A duplicate never needs the pointer and still reaches apply's own verdict.
func ReadSaveInputs(
	journal *domain.PreparationReadJournal, key domain.NumscriptEntryKey,
	readExists func(domain.NumscriptEntryKey) (bool, error),
	readLatest func(domain.NumscriptVersionKey) (string, error),
) (exists bool, latest string, failure domain.Describable, err error) {
	exists, failure, err = domain.ReadCatalogPresence(journal, attrcode.NumscriptContent, key,
		func() (bool, error) { return readExists(key) })
	if err != nil || failure != nil || exists {
		return exists, "", failure, err
	}

	versionKey := domain.NumscriptVersionKey{LedgerName: key.LedgerName, Name: key.Name}
	latest, failure, err = domain.ReadPreparationAttribute(journal, attrcode.NumscriptVersion, versionKey,
		func() (string, error) { return readLatest(versionKey) },
		func(version string) (string, bool) { return version, version != "" })

	return false, latest, failure, err
}
