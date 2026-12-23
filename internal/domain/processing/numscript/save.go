package numscript

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// SaveEffect describes the immutable entry and resulting latest pointer. Its
// fields are values so either caller can project it without aliasing the order.
type SaveEffect struct {
	Entry         domain.NumscriptEntryKey
	Content       string
	Description   string
	Pointer       domain.NumscriptVersionKey
	LatestVersion string
}

// DecideSave evaluates the library state after the caller's prerequisites.
// The slot check precedes the latest pointer read, which a duplicate never
// reaches. Both reads use the caller's view and preparation journal.
func DecideSave(
	ledger string, order raftcmdpb.SaveNumscriptOrderReader,
	journal *domain.PreparationReadJournal,
	readExists func(domain.NumscriptEntryKey) (bool, error),
	readLatest func(domain.NumscriptVersionKey) (string, error),
) (SaveEffect, domain.Describable, error) {
	entry := domain.NumscriptEntryKey{LedgerName: ledger, Name: order.GetName(), Version: order.GetVersion()}
	exists, failure, err := domain.ReadCatalogPresence(journal, attrcode.NumscriptContent, entry,
		func() (bool, error) { return readExists(entry) })
	if err != nil || failure != nil {
		return SaveEffect{}, failure, err
	}
	if exists {
		return SaveEffect{}, &domain.ErrNumscriptVersionAlreadyExists{Name: entry.Name, Version: entry.Version}, nil
	}

	pointer := domain.NumscriptVersionKey{LedgerName: ledger, Name: entry.Name}
	current, failure, err := domain.ReadPreparationAttribute(journal, attrcode.NumscriptVersion, pointer,
		func() (string, error) { return readLatest(pointer) },
		func(version string) (string, bool) { return version, version != "" })
	if err != nil || failure != nil {
		return SaveEffect{}, failure, err
	}

	latest := entry.Version
	if GreaterVersion(current, latest) {
		latest = current
	}

	return SaveEffect{
		Entry:         entry,
		Content:       order.GetContent(),
		Description:   order.GetDescription(),
		Pointer:       pointer,
		LatestVersion: latest,
	}, nil, nil
}
