package processing

import (
	"errors"
	"maps"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func processCreateLedger(ledger string, order *raftcmdpb.CreateLedgerOrder, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	s := ctx.Scope
	existing, err := s.Ledgers().Get(domain.LedgerKey{Name: ledger})
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return nil, domain.StoreFailure("loading ledger", err)
	}

	if err == nil {
		if existing.GetDeletedAt() != nil {
			return nil, &domain.ErrLedgerDeleted{Name: ledger}
		}

		return nil, &domain.ErrLedgerAlreadyExists{Name: ledger}
	}

	if err := validateMetadataAtApply(order.GetMetadata(), ctx); err != nil {
		return nil, err
	}

	// Validate initial account types if provided, then build a canonical map
	// for derived state. Iterate names in sorted order so the first invalid
	// pattern reported (chain-bound ErrInvalidPattern → AuditFailure) is
	// identical on every replica — a raw map range could surface a different
	// offending pattern per node (invariant #2). See EN-1521.
	//
	// The canonical map holds CLONES of the order-owned messages with each
	// clone's Name set to the authoritative map key. We MUST NOT mutate the
	// messages reachable from order.AccountTypes: the accepted order is
	// captured verbatim by marshalOrdersForAudit at apply time, so mutating
	// an embedded Name here would make the audited order diverge from what
	// was accepted — and, with an idempotency key, make the pre-processing
	// frozen outcome hash disagree with the checker's hash re-derived from
	// the audited order (EN-1533). Nil map values are rejected by the pattern
	// parser before cloning, so every entry cloned below is guaranteed non-nil.
	// RC.5 already validates every live creation, including unmarked proposals
	// from an old leader. Only pre-RC.5 audit replay keeps the legacy rule.
	validateInitialTypes := !ctx.auditReplay || ctx.hasCapability(capabilities.StrictAccountTypes)
	var canonicalAccountTypes map[string]*commonpb.AccountType
	var parsedAccountTypes map[string][]accounttype.PatternSegment
	if src := order.GetAccountTypes(); len(src) > 0 {
		canonicalAccountTypes = make(map[string]*commonpb.AccountType, len(src))
		if validateInitialTypes {
			parsedAccountTypes = make(map[string][]accounttype.PatternSegment, len(src))
		}
	}
	names := slices.Sorted(maps.Keys(order.GetAccountTypes()))
	for i, name := range names {
		at := order.GetAccountTypes()[name]
		if len(name) > domain.MaxAccountTypeNameLength {
			return nil, domain.ErrAccountTypeNameTooLong
		}
		if name == "" {
			return nil, &domain.ErrInvalidPattern{Pattern: "", Details: "account type name is required"}
		}
		if len(at.GetPattern()) > domain.MaxAccountTypePatternLength {
			return nil, domain.ErrAccountTypePatternTooLong
		}
		segments, err := accounttype.ParsePattern(at.GetPattern())
		if err != nil {
			return nil, &domain.ErrInvalidPattern{Pattern: at.GetPattern(), Details: err.Error()}
		}
		if validateInitialTypes {
			if err := accounttype.ValidateSegmentTypes(segments, at.GetSegmentTypes()); err != nil {
				return nil, &domain.ErrInvalidPattern{Pattern: at.GetPattern(), Details: err.Error()}
			}
			// Every preceding name was parsed and inserted successfully; the
			// sorted prefix preserves deterministic conflict selection.
			for _, existingName := range names[:i] {
				if accounttype.PatternsConflict(segments, parsedAccountTypes[existingName]) {
					existing := canonicalAccountTypes[existingName]

					return nil, &domain.ErrAccountTypeConflict{
						NewPattern:      at.GetPattern(),
						ExistingName:    existingName,
						ExistingPattern: existing.GetPattern(),
					}
				}
			}
		}
		clone := at.CloneVT()
		clone.Name = name
		canonicalAccountTypes[name] = clone
		if validateInitialTypes {
			parsedAccountTypes[name] = segments
		}
	}

	if _, exhausted := domain.CheckedNextLedgerID(s.GetNextLedgerID()); exhausted != nil {
		return nil, exhausted
	}
	createdAt := s.GetDate().Mutate()
	ledgerID := s.IncrementNextLedgerID()

	info := &commonpb.LedgerInfo{
		Name:                   ledger,
		Id:                     ledgerID,
		CreatedAt:              createdAt,
		Mode:                   order.GetMode(),
		MirrorSource:           order.GetMirrorSource(),
		AccountTypes:           canonicalAccountTypes,
		DefaultEnforcementMode: order.GetDefaultEnforcementMode(),
	}
	if ctx.metadataSchema == nil {
		info.MetadataSchema = populateInitialSchema(order.GetInitialSchema())
	}
	if ctx.accountTypes != nil {
		// The successful CreateLedger log seeds the isolated policy rows.
		info.AccountTypes = nil
	}
	s.Ledgers().Put(domain.LedgerKey{Name: ledger}, info)
	s.Boundaries().Put(domain.LedgerKey{Name: ledger}, &raftcmdpb.LedgerBoundaries{
		NextTransactionId: 1,
		NextLogId:         1,
	})

	for key, value := range order.GetMetadata() {
		s.LedgerMetadata().Put(domain.LedgerMetadataKey{LedgerName: ledger, Key: key}, value)
	}

	// The MirrorConfigChange signal (post-commit mirror worker
	// reconciliation) is derived from CreatedLedgerLog.Mode == MIRROR by
	// deriveSignals — see processor.go.

	// Build the log its OWN immutable snapshot — NOT `info.AccountTypes`
	// (mutated in place by processAddAccountType) nor the order-owned messages
	// (captured verbatim for audit). Clone each canonical entry so the log map
	// shares no mutable map or message with either the store or the order. The
	// clones carry the same map-key canonical Name, so CreatedLedgerLog.
	// ToLedgerInfo() reconstructs a LedgerInfo identical to the FSM-built one.
	var logAccountTypes map[string]*commonpb.AccountType
	if len(canonicalAccountTypes) > 0 {
		logAccountTypes = make(map[string]*commonpb.AccountType, len(canonicalAccountTypes))
		for k, v := range canonicalAccountTypes {
			logAccountTypes[k] = v.CloneVT()
		}
	}

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{
				Name:                   ledger,
				Metadata:               order.GetMetadata(),
				Id:                     ledgerID,
				CreatedAt:              createdAt,
				MetadataSchema:         populateInitialSchema(order.GetInitialSchema()),
				Mode:                   order.GetMode(),
				MirrorSource:           order.GetMirrorSource(),
				AccountTypes:           logAccountTypes,
				DefaultEnforcementMode: order.GetDefaultEnforcementMode(),
			},
		},
	}, nil
}

func processDeleteLedger(ledger string, ctx *Context) (*commonpb.LogPayload, domain.Describable) {
	s := ctx.Scope
	l, loadErr := loadLedger(s, ledger)
	if loadErr != nil {
		return nil, loadErr
	}

	l.DeletedAt = s.GetDate().Mutate()

	s.Ledgers().Put(domain.LedgerKey{Name: ledger}, l)

	// Delete the Boundary through the gated Scope with the command-envelope
	// key. Routing the cascade through the Scope (rather than the raw
	// Derived.Boundaries.Delete that WriteSet.Absorb used to perform)
	// consumes the SubAttrBoundary coverage admission declared for
	// DeleteLedger, keeping the coverage gate honoured (invariant #9). A
	// missing declaration surfaces as *ErrCoverageMiss instead of a silent
	// ungated delete. Future GetBoundaries calls — in this proposal and,
	// after Merge, in later ones — return domain.ErrNotFound as before.
	if err := s.Boundaries().Delete(domain.LedgerKey{Name: ledger}); err != nil {
		return nil, domain.StoreFailure("deleting ledger boundary", err)
	}
	// The physical data purge is derived from DeletedLedgerLog by
	// WriteSet.Absorb and runs in the same Merge (batch.DeleteLedgerData).

	// Index registry entries scoped to this ledger are NOT cleared here:
	//   - processApply rejects every same-batch Apply order with
	//     ErrLedgerDeleted (info.DeletedAt != nil), so no later order in
	//     this proposal will read a stale Index row.
	//   - WriteSet.Merge runs a Pebble range delete on
	//     [SubAttrIndex][ledgerName padded] (see batch.DeleteLedgerData)
	//     in this same apply, purging every entry — cache-resident or not.
	//   - All read paths (query.Compile, BucketService.ListIndexes) gate on
	//     LedgerInfo.DeletedAt and surface NotFound before reaching the
	//     registry, so orphan cache entries are unreachable.
	// An in-batch cache-iteration drop would only matter for a pathological
	// "delete then create on the same ledger" batch the DeletedAt guard
	// already rejects, and it would bypass the coverage gate (KeyStore.M
	// iter has no preload declaration). Dropping the loop keeps the
	// coverage invariant intact.

	return &commonpb.LogPayload{
		Type: &commonpb.LogPayload_DeleteLedger{
			DeleteLedger: &commonpb.DeletedLedgerLog{
				Name:      ledger,
				DeletedAt: l.GetDeletedAt(),
			},
		},
	}, nil
}
