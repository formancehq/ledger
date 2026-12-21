package numscript

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/pkg/semver"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// ResolveReference resolves an exact version or latest through the caller's
// view. It records or checks the latest pointer (when used) before reading the
// resolved content. An observed absence completes the trace before returning
// a business verdict. Loader failures remain separate from that verdict.
func ResolveReference(
	ledger, name, version string,
	journal *domain.PreparationReadJournal,
	readLatest func(domain.NumscriptVersionKey) (string, error),
	readContent func(domain.NumscriptEntryKey) (commonpb.NumscriptInfoReader, error),
) (commonpb.NumscriptInfoReader, domain.Describable, error) {
	if version == "latest" {
		key := domain.NumscriptVersionKey{LedgerName: ledger, Name: name}
		latest, journalErr, readErr := domain.ReadPreparationAttribute(journal, attrcode.NumscriptVersion, key,
			func() (string, error) { return readLatest(key) },
			func(version string) (string, bool) { return version, version != "" })
		if journalErr != nil {
			return nil, journalErr, nil
		}
		if readErr != nil {
			return nil, nil, fmt.Errorf("reading latest numscript %q: %w", name, readErr)
		}
		if latest == "" {
			return nil, missingReference(journal, name, ""), nil
		}

		version = latest
	}

	key := domain.NumscriptEntryKey{LedgerName: ledger, Name: name, Version: version}
	info, journalErr, readErr := domain.ReadPreparationAttribute(journal, attrcode.NumscriptContent, key,
		func() (commonpb.NumscriptInfoReader, error) { return readContent(key) },
		func(info commonpb.NumscriptInfoReader) (string, bool) {
			if info == nil {
				return "", false
			}

			return info.GetContent(), true
		})
	if journalErr != nil {
		return nil, journalErr, nil
	}
	if readErr != nil {
		return nil, nil, fmt.Errorf("reading numscript %q v%s: %w", name, version, readErr)
	}
	if info == nil {
		return nil, missingReference(journal, name, version), nil
	}

	return info, nil, nil
}

func missingReference(journal *domain.PreparationReadJournal, name, version string) domain.Describable {
	if failure := journal.Complete(); failure != nil {
		return failure
	}

	return &domain.ErrNumscriptNotFound{Name: name, Version: version}
}

// GreaterVersion compares two library versions. An absent or invalid version
// never takes precedence over a canonical version.
func GreaterVersion(candidate, current string) bool {
	version, err := semver.Parse(candidate)
	if err != nil {
		return false
	}
	previous, err := semver.Parse(current)

	return err != nil || version.Compare(previous) > 0
}
