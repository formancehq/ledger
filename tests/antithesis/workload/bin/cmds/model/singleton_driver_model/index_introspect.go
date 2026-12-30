package main

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// The three registry read RPCs answer from the index registry, an FSM
// projection of the CreateIndex / DropIndex / RemoveMetadataFieldType log
// stream — exactly the state the model's index map tracks, cascade included. So
// registry membership is checked for equality, not bounded.
//
// What is NOT checked, and why: build_status is informational and advances with
// the backfill; created_at is server-stamped; and IndexEntry's cursor,
// current_version and pending_version come from a readstore snapshot taken
// beside the main-store handle, so they belong to a different fold point than
// the registry entry they arrive with. current_version against the registry's
// forward_encoding_version would be a cross-store comparison for the same
// reason, and nothing documents pending_version > current_version as an
// invariant, so neither relation is asserted.
func runIndexIntrospection(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	switch generation.Choice(src, []uint8{0, 1, 2, 3}) {
	case 0:
		runIndexList(src, ctx, client, c)
	case 1:
		runIndexGet(src, ctx, client, c)
	case 2:
		runIndexListFleet(src, ctx, client, c)
	default:
		runIndexEntryStatus(src, ctx, client, c)
	}
}

// pickIntrospectIndex chooses an index id to look up: one the workload churns,
// one of the ledger's declared metadata fields (whose registry entry the removal
// cascade takes with the declaration), or — one in four — an id the workload
// never registers, so the NotFound side is reached as often as the served one.
func pickIntrospectIndex(src *generation.Source, c *Checker, ledger string) *commonpb.IndexID {
	if oneIn(src, 4) {
		return indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "unregistered-"+metaKey(src))
	}

	c.mu.Lock()
	ls := c.modelState.Ledger(ledger)
	c.mu.Unlock()

	// A published state is never mutated, so the declared-field walk is safe
	// outside the lock.
	all := workloadIndexes()

	for _, target := range []commonpb.TargetType{
		commonpb.TargetType_TARGET_TYPE_ACCOUNT,
		commonpb.TargetType_TARGET_TYPE_TRANSACTION,
	} {
		for key := range ls.FieldTypesFor(target).All() {
			id := indexes.MetadataID(target, key)
			all = append(all, workloadIndex{id, indexes.Canonical(id)})
		}
	}

	return all[src.Intn(len(all))].id
}

// runIndexList streams one ledger's registry entries and checks the canonical
// set against the model. SCOPE_LEDGER filters on an exact ledger match and
// answers NotFound for a ledger the bucket does not hold, so a served listing is
// that ledger's whole registry and an equality check is exact.
func runIndexList(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	ledger, absent := pickLedgerReadTarget(src, c.ledgerNamesSnapshot(), 2)

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	stream, err := client.ListIndexes(readCtx, &servicepb.ListIndexesRequest{
		Scope:  servicepb.ListIndexesRequest_SCOPE_LEDGER,
		Ledger: ledger,
	})

	var entries []*commonpb.Index
	if err == nil {
		entries, err = drainStream(stream)
	}

	// High-water at the read's response: only bulks dispatched by now could be
	// reflected in what the server returned.
	maxTicket := c.ticketSeq.Load()

	if err != nil {
		if internal.IsTransient(err) || isShutdownError(err) {
			return
		}

		if status.Code(err) == codes.NotFound {
			if absent {
				// Coverage: SCOPE_LEDGER on an unknown ledger must say NotFound
				// rather than answer with an empty listing.
				assert.Reachable("singleton_driver_model: index listing on an absent ledger returned NotFound", internal.Details{"ledger": ledger})

				return
			}

			c.validateLedgerNotFound(readAt{maxTicket: maxTicket}, ledger, "ListIndexes")

			return
		}

		assert.Unreachable("singleton_driver_model: ListIndexes returned unexpected error", internal.Details{
			"ledger": ledger,
			"absent": absent,
			"error":  err.Error(),
		})

		return
	}

	if absent {
		assert.Unreachable("singleton_driver_model: index listing served a ledger outside the fleet", internal.Details{
			"ledger": ledger,
			"count":  len(entries),
		})

		return
	}

	served := make(map[string]bool, len(entries))
	versions := make(map[string]uint32, len(entries))

	for _, idx := range entries {
		if idx.GetId() == nil || idx.GetLedger() != ledger {
			assert.Unreachable("singleton_driver_model: index listing violated its scope", internal.Details{
				"ledger":      ledger,
				"entryLedger": idx.GetLedger(),
				"hasID":       idx.GetId() != nil,
			})

			return
		}

		canonical := indexes.Canonical(idx.GetId())
		if served[canonical] {
			assert.Unreachable("singleton_driver_model: index listing repeated an entry", internal.Details{
				"ledger": ledger,
				"index":  canonical,
			})

			return
		}

		served[canonical] = true
		versions[canonical] = idx.GetForwardEncodingVersion()
	}

	if c.matchesModel(maxTicket, "INDEXLIST", func(base oracle.GlobalState) bool {
		return indexSetEqual(base.Ledger(ledger), served) && indexVersionsEqual(base.Ledger(ledger), versions)
	}) {
		// Coverage: a registry listing matched the model's declared set.
		assert.Reachable("singleton_driver_model: index listing validated", internal.Details{
			"ledger": ledger,
			"count":  len(served),
		})

		return
	}

	assert.Unreachable("singleton_driver_model: index listing outside model", internal.Details{
		"ledger":       ledger,
		"serverIdx":    joinSortedKeys(served),
		"modelIndexes": c.modelIndexList(ledger),
		"foldDiag":     c.foldDiag(maxTicket),
	})
}

// indexSetEqual reports whether a base's declared index set is exactly served.
func indexSetEqual(ls oracle.LedgerState, served map[string]bool) bool {
	declared := 0

	for canonical := range ls.Indexes().All() {
		if !served[canonical] {
			return false
		}

		declared++
	}

	return declared == len(served)
}

// indexVersionsEqual reports whether every served forward_encoding_version is
// the base's.
func indexVersionsEqual(ls oracle.LedgerState, served map[string]uint32) bool {
	for canonical, version := range served {
		if want, ok := ls.IndexVersion(canonical); !ok || want != version {
			return false
		}
	}

	return true
}

// runIndexListFleet streams the registry across the whole bucket, in one of the
// two scopes that take no ledger. SCOPE_BUCKET keeps only entries with an empty
// ledger; SCOPE_ALL keeps every entry whose owning ledger still exists, so a
// deleted ledger's entries must be gone from it.
//
// The model declares no bucket-scoped index of its own, so the bucket arm is
// one-sided: it pins the scope's own contract (every entry ledger-less) without
// claiming to know the set. The ledger-scoped half of SCOPE_ALL is exact — it
// must be the union of the live fleet's registries, ledger by ledger.
func runIndexListFleet(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	bucketScope := oneIn(src, 2)
	scope := servicepb.ListIndexesRequest_SCOPE_ALL
	if bucketScope {
		scope = servicepb.ListIndexesRequest_SCOPE_BUCKET
	}

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	stream, err := client.ListIndexes(readCtx, &servicepb.ListIndexesRequest{Scope: scope})

	var entries []*commonpb.Index
	if err == nil {
		entries, err = drainStream(stream)
	}

	maxTicket := c.ticketSeq.Load()

	if err != nil {
		if internal.IsTransient(err) || isShutdownError(err) {
			return
		}

		assert.Unreachable("singleton_driver_model: bucket-wide ListIndexes returned unexpected error", internal.Details{
			"scope": scope.String(),
			"error": err.Error(),
		})

		return
	}

	// Entries partitioned by owning ledger; "" is the bucket-scoped slot.
	byLedger := map[string]map[string]bool{}

	for _, idx := range entries {
		if idx.GetId() == nil {
			assert.Unreachable("singleton_driver_model: bucket-wide index listing served an entry with no id", internal.Details{"scope": scope.String()})

			return
		}

		owner := idx.GetLedger()
		if bucketScope && owner != "" {
			assert.Unreachable("singleton_driver_model: bucket-scoped index listing served a ledger's entry", internal.Details{
				"ledger": owner,
				"index":  indexes.Canonical(idx.GetId()),
			})

			return
		}

		canonical := indexes.Canonical(idx.GetId())
		if byLedger[owner] == nil {
			byLedger[owner] = map[string]bool{}
		}

		if byLedger[owner][canonical] {
			assert.Unreachable("singleton_driver_model: bucket-wide index listing repeated an entry", internal.Details{
				"scope":  scope.String(),
				"ledger": owner,
				"index":  canonical,
			})

			return
		}

		byLedger[owner][canonical] = true
	}

	if bucketScope {
		// Coverage: the bucket scope answered with only ledger-less entries.
		assert.Reachable("singleton_driver_model: bucket-scoped index listing validated", internal.Details{"count": len(entries)})

		return
	}

	mayVanish := c.ledgersDeletedInSomeBase(maxTicket)

	if !c.matchesModel(maxTicket, "INDEXLISTALL", func(base oracle.GlobalState) bool {
		return indexListingMatches(base, byLedger, mayVanish)
	}) {
		assert.Unreachable("singleton_driver_model: bucket-wide index listing outside model", internal.Details{
			"ledgers": len(byLedger),
			"entries": len(entries),
			"served":  describeIndexOwners(byLedger),
		})

		return
	}

	// Coverage: the fleet-wide scope named every live ledger's registry and no
	// deleted ledger's.
	assert.Reachable("singleton_driver_model: fleet-wide index listing validated", internal.Details{"entries": len(entries)})
}

// describeIndexOwners renders a served bucket-wide listing as sorted
// "ledger=count" entries for a finding.
func describeIndexOwners(byLedger map[string]map[string]bool) string {
	parts := make([]string, 0, len(byLedger))
	for owner, set := range byLedger {
		parts = append(parts, fmt.Sprintf("%s=%d", owner, len(set)))
	}
	slices.Sort(parts)

	return "[" + strings.Join(parts, ",") + "]"
}

// runIndexGet reads one registry entry by id.
func runIndexGet(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	ledger, absent := pickLedgerReadTarget(src, c.ledgerNamesSnapshot(), 2)
	id := pickIntrospectIndex(src, c, ledger)
	canonical := indexes.Canonical(id)

	// An empty ledger addresses the bucket-scoped slot rather than a ledger's,
	// so it is a different registry key, not a malformed request. The workload
	// registers nothing there, so the lookup must miss — never answer with a
	// ledger's entry that happens to share the canonical id.
	if oneIn(src, 8) {
		runBucketIndexGet(ctx, client, c, id, canonical)

		return
	}

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	idx, err := client.GetIndex(readCtx, &servicepb.GetIndexRequest{Ledger: ledger, Id: id})

	maxTicket := c.ticketSeq.Load()

	found, ok := c.classifyIndexLookup("GetIndex", ledger, canonical, absent, err)
	if !ok {
		return
	}

	if found && (idx.GetLedger() != ledger || indexes.Canonical(idx.GetId()) != canonical) {
		assert.Unreachable("singleton_driver_model: index lookup answered with another entry", internal.Details{
			"rpc":          "GetIndex",
			"ledger":       ledger,
			"askedIndex":   canonical,
			"servedLedger": idx.GetLedger(),
			"servedIndex":  indexes.Canonical(idx.GetId()),
		})

		return
	}

	if c.validateIndexPresence(maxTicket, "GetIndex", ledger, canonical, found, idx.GetForwardEncodingVersion()) {
		// Coverage: a registry point read agreed with the model on presence.
		assert.Reachable("singleton_driver_model: index lookup validated", internal.Details{
			"ledger": ledger,
			"index":  canonical,
			"found":  found,
		})
	}
}

// runBucketIndexGet looks an id up in the bucket-scoped slot, which no ledger
// owns. The model declares nothing there, so the only legal outcomes are
// NotFound or an entry that is itself ledger-less — a ledger's entry surfacing
// here would mean the two keyspaces had been conflated.
func runBucketIndexGet(ctx context.Context, client servicepb.BucketServiceClient, c *Checker, id *commonpb.IndexID, canonical string) {
	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	idx, err := client.GetIndex(readCtx, &servicepb.GetIndexRequest{Id: id})
	if err != nil {
		if internal.IsTransient(err) || isShutdownError(err) {
			return
		}

		if status.Code(err) == codes.NotFound {
			// Coverage: the bucket-scoped slot is a keyspace of its own, and a
			// ledger's index is not reachable through it.
			assert.Reachable("singleton_driver_model: bucket-scoped index lookup returned NotFound", internal.Details{"index": canonical})

			return
		}

		assert.Unreachable("singleton_driver_model: bucket-scoped index lookup returned unexpected error", internal.Details{
			"index": canonical,
			"error": err.Error(),
		})

		return
	}

	if idx.GetLedger() != "" {
		assert.Unreachable("singleton_driver_model: bucket-scoped index lookup answered with a ledger's entry", internal.Details{
			"index":        canonical,
			"servedLedger": idx.GetLedger(),
		})
	}
}

// runIndexEntryStatus reads one index's status view. Only the registry entry it
// carries is checked; the backfill cursor and per-replica versions beside it come
// from a readstore snapshot at its own fold point.
func runIndexEntryStatus(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	ledger, absent := pickLedgerReadTarget(src, c.ledgerNamesSnapshot(), 2)
	id := pickIntrospectIndex(src, c, ledger)
	canonical := indexes.Canonical(id)

	c.mu.Lock()
	readID := c.registerRead()
	c.mu.Unlock()
	defer c.finishRead(readID)

	readCtx := metadata.AppendToOutgoingContext(ctx, "x-consistency", "linearizable")

	entry, err := client.GetIndexEntryStatus(readCtx, &servicepb.GetIndexEntryStatusRequest{Ledger: ledger, Id: id})

	maxTicket := c.ticketSeq.Load()

	found, ok := c.classifyIndexLookup("GetIndexEntryStatus", ledger, canonical, absent, err)
	if !ok {
		return
	}

	if found && (entry.GetLedger() != ledger || indexes.Canonical(entry.GetIndex().GetId()) != canonical) {
		assert.Unreachable("singleton_driver_model: index lookup answered with another entry", internal.Details{
			"rpc":          "GetIndexEntryStatus",
			"ledger":       ledger,
			"askedIndex":   canonical,
			"servedLedger": entry.GetLedger(),
			"servedIndex":  indexes.Canonical(entry.GetIndex().GetId()),
		})

		return
	}

	if c.validateIndexPresence(maxTicket, "GetIndexEntryStatus", ledger, canonical, found, entry.GetIndex().GetForwardEncodingVersion()) {
		// Coverage: a status view agreed with the model on presence.
		assert.Reachable("singleton_driver_model: index status validated", internal.Details{
			"ledger": ledger,
			"index":  canonical,
			"found":  found,
		})
	}
}

// classifyIndexLookup turns a registry point read's outcome into "the server
// says the entry is there". A NotFound is ambiguous on the wire — the ledger or
// the index can be the missing one — so an absent-ledger probe consumes it here
// and only a fleet ledger's answer reaches the presence check. ok=false means the
// outcome was handled (a transient, a shutdown, or a finding already raised).
func (c *Checker) classifyIndexLookup(rpc, ledger, canonical string, absent bool, err error) (found, ok bool) {
	if err == nil {
		if absent {
			assert.Unreachable("singleton_driver_model: index lookup served a ledger outside the fleet", internal.Details{
				"rpc":    rpc,
				"ledger": ledger,
				"index":  canonical,
			})

			return false, false
		}

		return true, true
	}

	if internal.IsTransient(err) || isShutdownError(err) {
		return false, false
	}

	if status.Code(err) != codes.NotFound {
		assert.Unreachable("singleton_driver_model: index lookup returned unexpected error", internal.Details{
			"rpc":    rpc,
			"ledger": ledger,
			"index":  canonical,
			"absent": absent,
			"error":  err.Error(),
		})

		return false, false
	}

	if absent {
		// Coverage: a ledger outside the fleet must resolve NotFound.
		assert.Reachable("singleton_driver_model: index lookup on an absent ledger returned NotFound", internal.Details{
			"rpc":    rpc,
			"ledger": ledger,
		})

		return false, false
	}

	return false, true
}

// validateIndexPresence checks a registry point read against the candidate
// bases. Both directions are findings: an entry served for an index no base
// declares is a projection row the log stream never authorised, and a NotFound
// for one every base declares is a row the registry lost.
//
// version is the served forward_encoding_version, held to the base's when the
// read found the index.
func (c *Checker) validateIndexPresence(maxTicket uint64, rpc, ledger, canonical string, found bool, version uint32) bool {
	if c.matchesModel(maxTicket, "INDEXPRESENCE", func(base oracle.GlobalState) bool {
		exists, _ := base.Ledger(ledger).IndexState(canonical)
		if !found {
			return !exists
		}

		want, _ := base.Ledger(ledger).IndexVersion(canonical)

		return exists && want == version
	}) {
		return true
	}

	assert.Unreachable("singleton_driver_model: index presence outside model", internal.Details{
		"rpc":          rpc,
		"ledger":       ledger,
		"index":        canonical,
		"servedFound":  found,
		"version":      version,
		"modelIndexes": c.modelIndexList(ledger),
		"foldDiag":     c.foldDiag(maxTicket),
	})

	return false
}

// modelIndexList renders the committed declared index set for finding
// diagnostics. Acquires c.mu.
func (c *Checker) modelIndexList(ledger string) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	var out []string
	for canonical := range c.modelState.Ledger(ledger).Indexes().All() {
		out = append(out, canonical)
	}

	sort.Strings(out)

	return strings.Join(out, ",")
}

// joinSortedKeys renders a canonical set in a stable order.
func joinSortedKeys(set map[string]bool) string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}

	sort.Strings(out)

	return strings.Join(out, ",")
}

// indexListingMatches reports whether base explains a fleet-wide listing. The
// handler streams the registry from an iterator opened at the start but checks
// each owning ledger's liveness later, against the live store: a ledger live in
// base may have been deleted by the time its rows were checked, so a ledger in
// mayVanish may contribute nothing instead of base's whole set.
//
// TODO: this tolerates a server torn read. Once ListIndexes reads the registry
// and ledger liveness from one snapshot, drop mayVanish so a listing must match
// a single base.
func indexListingMatches(base oracle.GlobalState, byLedger map[string]map[string]bool, mayVanish map[string]bool) bool {
	live := base.LiveLedgers()
	for _, ledger := range live {
		if len(byLedger[ledger]) == 0 && mayVanish[ledger] {
			continue
		}

		if !indexSetEqual(base.Ledger(ledger), byLedger[ledger]) {
			return false
		}
	}

	// A ledger the base does not hold live must contribute nothing.
	for owner := range byLedger {
		if owner != "" && !slices.Contains(live, owner) {
			return false
		}
	}

	return true
}

// ledgersDeletedInSomeBase names the ledgers live in some candidate base at
// maxTicket and not in another. Acquires c.mu.
func (c *Checker) ledgersDeletedInSomeBase(maxTicket uint64) map[string]bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	bases := 0
	liveIn := map[string]int{}
	c.candidateBases(maxTicket, func(base oracle.GlobalState) bool {
		bases++
		for _, ledger := range base.LiveLedgers() {
			liveIn[ledger]++
		}

		return false
	})

	out := map[string]bool{}
	for ledger, n := range liveIn {
		if n < bases {
			out[ledger] = true
		}
	}

	return out
}
