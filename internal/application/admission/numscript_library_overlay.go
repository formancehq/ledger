package admission

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
)

type numscriptLibraryOverlay struct {
	numscriptEntries map[domain.NumscriptEntryKey]string
	numscriptLatest  map[domain.NumscriptVersionKey]string
}

func newNumscriptLibraryOverlay() *numscriptLibraryOverlay {
	return &numscriptLibraryOverlay{
		numscriptEntries: make(map[domain.NumscriptEntryKey]string),
		numscriptLatest:  make(map[domain.NumscriptVersionKey]string),
	}
}

func (o *numscriptLibraryOverlay) recordNumscriptSave(effect numscript.SaveEffect) {
	o.numscriptEntries[effect.Entry] = effect.Content
	o.numscriptLatest[effect.Pointer] = effect.LatestVersion
}
