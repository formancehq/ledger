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

func (o *numscriptLibraryOverlay) recordNumscriptSave(ledger, name, version, content string) {
	o.numscriptEntries[domain.NumscriptEntryKey{LedgerName: ledger, Name: name, Version: version}] = content
	key := domain.NumscriptVersionKey{LedgerName: ledger, Name: name}
	if current, ok := o.numscriptLatest[key]; !ok || numscript.GreaterVersion(version, current) {
		o.numscriptLatest[key] = version
	}
}
