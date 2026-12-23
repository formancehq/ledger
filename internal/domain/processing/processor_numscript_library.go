package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/pkg/semver"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// processSaveNumscript appends an immutable version to the library. The version
// must be an explicit full semver; content entries are immutable, and the
// per-name latest pointer is maintained as the greatest stored semver.
func processSaveNumscript(ledger string, order *raftcmdpb.SaveNumscriptOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	s := ctx.Scope

	if err := domain.ValidateNumscriptName(order.GetName()); err != nil {
		return nil, err
	}

	if order.GetContent() == "" {
		return nil, domain.ErrNumscriptContentRequired
	}

	if err := domain.ValidateNumscriptDescription(order.GetDescription()); err != nil {
		return nil, err
	}

	// Validate the script parses correctly (before ledger check, so syntax errors
	// are reported regardless of ledger existence).
	if _, err := ctx.NumscriptCache.GetOrParse(order.GetContent()); err != nil {
		return nil, &domain.ErrNumscriptParse{Details: err.Error()}
	}

	// Save requires an explicit full semver — no "latest", no partial selectors.
	if _, err := semver.Parse(order.GetVersion()); err != nil {
		return nil, &domain.ErrNumscriptInvalidVersion{Version: order.GetVersion()}
	}

	if _, loadErr := loadLiveLedgerReader(ctx, ledger); loadErr != nil {
		return nil, loadErr
	}

	// The existence check precedes the latest pointer read. A changed slot
	// can make apply reach the pointer, whose key was declared at admission.
	journal := ctx.preparation.reads
	if journal != nil {
		journal.VerifyCoveredReads(s.IsCovered)
	}
	effect, failure, readErr := numscript.DecideSave(ledger, order.AsReader(), journal,
		func(key domain.NumscriptEntryKey) (bool, error) {
			return s.NumscriptVersionExists(key.LedgerName, key.Name, key.Version)
		},
		func(key domain.NumscriptVersionKey) (string, error) {
			return s.GetNumscriptLatestVersion(key.LedgerName, key.Name)
		})
	if readErr != nil {
		return nil, domain.StoreFailure("reading numscript library for save", readErr)
	}
	if failure != nil {
		return nil, failure
	}

	info := &commonpb.NumscriptInfo{
		Name:        effect.Entry.Name,
		Content:     effect.Content,
		Version:     effect.Entry.Version,
		CreatedAt:   s.GetDate().Mutate(),
		Ledger:      effect.Entry.LedgerName,
		Description: effect.Description,
	}

	// PutNumscript sets the pointer to the inserted version. Restore the
	// decided pointer when the new version is older.
	s.PutNumscript(effect.Entry.LedgerName, info)
	if effect.LatestVersion != effect.Entry.Version {
		s.SetNumscriptLatestVersion(effect.Pointer.LedgerName, effect.Pointer.Name, effect.LatestVersion)
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_SavedNumscript{
			SavedNumscript: &commonpb.SavedNumscriptLog{
				Info: info,
			},
		},
	}, nil
}
