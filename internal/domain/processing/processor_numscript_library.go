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
	key := domain.NumscriptEntryKey{LedgerName: ledger, Name: order.GetName(), Version: order.GetVersion()}
	exists, current, journalErr, readErr := numscript.ReadSaveInputs(journal, key,
		func(key domain.NumscriptEntryKey) (bool, error) {
			return s.NumscriptVersionExists(key.LedgerName, key.Name, key.Version)
		},
		func(key domain.NumscriptVersionKey) (string, error) {
			return s.GetNumscriptLatestVersion(key.LedgerName, key.Name)
		})
	if readErr != nil {
		return nil, domain.StoreFailure("reading numscript library for save", readErr)
	}
	if journalErr != nil {
		return nil, journalErr
	}
	if exists {
		return nil, &domain.ErrNumscriptVersionAlreadyExists{Name: order.GetName(), Version: order.GetVersion()}
	}

	info := &commonpb.NumscriptInfo{
		Name:        order.GetName(),
		Content:     order.GetContent(),
		Version:     order.GetVersion(),
		CreatedAt:   s.GetDate().Mutate(),
		Ledger:      ledger,
		Description: order.GetDescription(),
	}

	// Write the immutable content and advance the latest pointer to the greatest
	// stored semver. Any unused semver may be added out of order, so the pointer
	// is max(current, new): PutNumscript sets it to the new version, then we
	// restore a greater pre-existing pointer if one existed.
	s.PutNumscript(ledger, info)

	if current != "" && numscript.GreaterVersion(current, order.GetVersion()) {
		s.SetNumscriptLatestVersion(ledger, order.GetName(), current)
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_SavedNumscript{
			SavedNumscript: &commonpb.SavedNumscriptLog{
				Info: info,
			},
		},
	}, nil
}
