package main

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// Index lifecycle. The query surface has index-backed conditions the compiler
// serves only from created indexes: AccountHasAsset (account-by-asset builtin)
// and AccountBalance (balance builtin) on accounts, and reference / date
// builtins on transactions. To exercise those paths with validated results
// (not just the not-found rejection), the generator emits CreateIndex /
// DropIndex bulks for each (workloadIndexes) and the model tracks each index's
// lifecycle:
//
//   - absent — no index. A has-asset query must be rejected (FailedPrecondition).
//   - ambiguous — created, but not yet confirmed READY on every replica. A query
//     may return a validated window OR be rejected not-ready, both legal (a
//     replica whose initial backfill hasn't flipped CurrentVersion>0 rejects it).
//   - active — the readiness poller confirmed CurrentVersion>0 on every reachable
//     replica. A query must return a validated window; a not-ready rejection is
//     now a finding.
//
// CreateIndex adds the index ambiguous; the poller promotes it to active once
// every replica reports it live, and demotes it back to ambiguous whenever a
// replica reports it not-ready again (a restored node rebuilding its read-store).
// DropIndex removes it instantly — the drop order sits in the committed prefix a
// linearizable read issued after its response must observe.

// assetIndexID is the account-by-asset builtin index the has-asset condition is
// served from. assetIndexCanonical is its stable map key.
func assetIndexID() *commonpb.IndexID {
	return indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET)
}

var assetIndexCanonical = indexes.Canonical(assetIndexID())

// workloadTxBuiltins are the transaction builtin indexes the generator churns:
// the index-backed leaves of the transactions filter grammar (reference, the
// three date fields, and the three address-role account→tx mappings).
var workloadTxBuiltins = []commonpb.TransactionBuiltinIndex{
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS,
	commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS,
}

// addressRoleBuiltin maps an address role to the tx builtin index serving it —
// the model's copy of the compiler's txAddressIndexID.
func addressRoleBuiltin(role commonpb.AddressRole) commonpb.TransactionBuiltinIndex {
	switch role {
	case commonpb.AddressRole_ADDRESS_ROLE_SOURCE:
		return commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS
	case commonpb.AddressRole_ADDRESS_ROLE_DESTINATION:
		return commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS
	default:
		return commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS
	}
}

// txBuiltinCanonical returns the canonical IndexID string of a tx builtin — the
// model's index-map key the filter classifier and the lifecycle validation
// share.
func txBuiltinCanonical(field commonpb.TransactionBuiltinIndex) string {
	return indexes.Canonical(indexes.TxBuiltinID(field))
}

// workloadIndex is one index the generator churns: its wire ID and canonical key.
type workloadIndex struct {
	id        *commonpb.IndexID
	canonical string
}

// workloadIndexes is every index the workload creates and drops: the
// account-by-asset and balance builtins, the tx builtins, and the log-date
// builtin the LOGS date filters are served from.
func workloadIndexes() []workloadIndex {
	out := []workloadIndex{
		{assetIndexID(), assetIndexCanonical},
		{balanceIndexID(), balanceIndexCanonical},
		{logDateIndexID(), logDateIndexCanonical},
	}
	for _, field := range workloadTxBuiltins {
		out = append(out, workloadIndex{indexes.TxBuiltinID(field), txBuiltinCanonical(field)})
	}

	return out
}

// indexStateLabel renders an index's model lifecycle state for finding details.
// indexStateLabelFull renders one canonical's model state, retype window
// included, for finding diagnostics.
func indexStateLabelFull(ls oracle.LedgerState, canon string) string {
	exists, active := ls.IndexState(canon)
	label := indexStateLabel(exists, active)
	if oldTypes, open := ls.RetypeWindow(canon); open {
		parts := make([]string, len(oldTypes))
		for i, t := range oldTypes {
			parts[i] = fmt.Sprintf("%d", t)
		}
		label += fmt.Sprintf("+window(old=%s)", strings.Join(parts, ","))
	}

	return label
}

func indexStateLabel(exists, active bool) string {
	switch {
	case !exists:
		return "absent"
	case active:
		return "active"
	default:
		return "ambiguous"
	}
}

// --- has-asset evaluation ------------------------------------------------

// workloadAsset is a (base, precision) pair matching one of the workload's asset
// strings (config.go assets), so a has-asset filter built from it can match the
// accounts those postings touched.
type workloadAsset struct {
	base      string
	precision uint32
}

// workloadAssets mirrors config.go assets {"USD/2","EUR/2","COIN"} split into
// (base, precision) via the server's asset-string convention (no "/N" suffix
// means precision 0).
var workloadAssets = []workloadAsset{{"USD", 2}, {"EUR", 2}, {"COIN", 0}}

// accountHasAsset reports whether addr is in the account-by-asset index for
// (assetBase, precision): whether it holds a volume cell of that asset in any
// color. An account whose cells were all purged no longer matches.
func accountHasAsset(ls oracle.LedgerState, addr, assetBase string, precision uint32) bool {
	return ls.HoldsAsset(addr, assetBase, precision)
}

// assetWindow is the model's prediction of a bare has-asset ListAccounts page:
// the accounts holding (base, precision), in address order (reversed when
// reverse), with the exclusive cursor applied and capped at pageSize —
// mirroring accountWindow's pagination.
func assetWindow(ls oracle.LedgerState, base string, precision uint32, cursor string, pageSize int, reverse bool) []string {
	window := ls.AssetHolders(base, precision)

	if reverse {
		reverseStrings(window)
	}

	if cursor != "" {
		kept := window[:0]
		for _, addr := range window {
			if reverse && addr >= cursor || !reverse && addr <= cursor {
				continue
			}

			kept = append(kept, addr)
		}
		window = kept
	}

	if len(window) > pageSize {
		window = window[:pageSize]
	}

	return window
}

// hasAssetTarget extracts the (base, precision) of a bare AccountHasAsset filter.
func hasAssetTarget(f *commonpb.QueryFilter) (base string, precision uint32, ok bool) {
	if ha, isHA := f.GetFilter().(*commonpb.QueryFilter_AccountHasAsset); isHA {
		return ha.AccountHasAsset.GetAssetBase(), ha.AccountHasAsset.GetPrecision(), true
	}

	return "", 0, false
}

// --- asset-filter generation ---------------------------------------------

// genAccountAssetFilter rolls an AccountHasAsset leaf on a random workload
// asset — the account-by-asset lifecycle path. Bare, its result set is exactly
// AssetHolders(base, precision); under a combinator, matchAccountFilterIn
// composes it with the current-account leaves.
func genAccountAssetFilter(src *generation.Source) *commonpb.QueryFilter {
	a := workloadAssets[int(generation.Choice(src, []uint8{0, 1, 2}))]

	switch {
	case oneIn(src, 16):
		// A precision the index's one-byte cell cannot hold: rejected at
		// compile time once the index is ready.
		return filterHasAsset(a.base, math.MaxUint8+1+uint32(src.Uint64Range(0, 1000-1))) // #nosec G115 -- the generator bounds the offset to 999.
	case oneIn(src, 8):
		// A cell nothing ever touched: a workload base under another precision,
		// or a base the workload never posts.
		if oneIn(src, 2) {
			return filterHasAsset(a.base, a.precision+4)
		}

		return filterHasAsset("ZZZ", 0)
	default:
		return filterHasAsset(a.base, a.precision)
	}
}

// hasAssetPrecisionOverflow reports whether f is a bare has-asset leaf whose
// precision exceeds the index cell.
func hasAssetPrecisionOverflow(f *commonpb.QueryFilter) bool {
	return f.GetAccountHasAsset() != nil && f.GetAccountHasAsset().GetPrecision() > math.MaxUint8
}

// --- asset-index query validation ----------------------------------------

// validateAssetAccountQuery validates a ListAccounts query whose only index need
// is the account-by-asset builtin. The legal outcomes depend on that index's
// lifecycle in each candidate base:
//
//   - a result set is legal iff some base holds the index (ambiguous or active)
//     and its ordered window equals the streamed accounts position-for-position;
//   - a not-ready rejection (ErrIndexNotFound as FailedPrecondition + reason
//     INDEX_NOT_FOUND, or ErrIndexBuilding as Unavailable + reason
//     INDEX_BUILDING) is legal iff some base does not hold the index active
//     (absent or ambiguous).
//
// Any other error code is a finding. So is a result set no base can produce
// (spurious rows without the index) and a rejection when every base has the index
// active (ready everywhere, yet rejected).
func (c *Checker) validateAssetAccountQuery(maxTicket uint64, ledger string, filter *commonpb.QueryFilter, cursor string, pageSize int, reverse bool, serverAccts []*commonpb.Account, next string, err error) {
	if err != nil && !isIndexNotFound(err) && !isIndexNotReady(err) {
		assert.Unreachable("singleton_driver_model: asset-index account query returned unexpected error", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"error":  err.Error(),
		})

		return
	}

	base, precision, ok := hasAssetTarget(filter)
	if !ok {
		assert.Unreachable("singleton_driver_model: asset-index query filter is not a bare has-asset leaf", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
		})

		return
	}

	gotResults := err == nil

	matched := c.matchesModel(maxTicket, "AQUERY-IDX", func(cand oracle.GlobalState) bool {
		ls, live := liveLedgerState(cand, ledger)
		if !live {
			return false
		}
		exists, active := ls.IndexState(assetIndexCanonical)

		if !gotResults {
			// A not-ready rejection is legal unless the index is active here.
			return !exists || !active
		}

		if !exists {
			return false // rows require the index present
		}

		want := assetWindow(ls, base, precision, cursor, pageSize+1, reverse)

		more := cursorForbidden
		if len(want) > pageSize {
			want = want[:pageSize]
			more = cursorRequired
		}

		if len(want) != len(serverAccts) {
			return false
		}

		for i, addr := range want {
			if serverAccts[i].GetAddress() != addr || !accountMatches(ls, addr, serverAccts[i]) {
				return false
			}
		}

		return nextCursorLegal(next, more, lastAccountKey(serverAccts), len(serverAccts), pageSize)
	})

	c.noteQueryCoverage(ledger, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, filter,
		map[string]struct{}{assetIndexCanonical: {}}, matched && gotResults, len(serverAccts))

	if matched {
		if gotResults {
			assert.Reachable("singleton_driver_model: asset-index account query served results", internal.Details{"ledger": ledger})
		} else {
			assert.Reachable("singleton_driver_model: asset-index account query gated", internal.Details{"ledger": ledger})
		}

		return
	}

	c.mu.Lock()
	modelLS := c.modelState.Ledger(ledger)
	exists, active := modelLS.IndexState(assetIndexCanonical)
	modelWindow := assetWindow(modelLS, base, precision, cursor, pageSize, reverse)
	c.mu.Unlock()

	details := internal.Details{
		"ledger":     ledger,
		"filter":     describeFilter(filter),
		"cursor":     cursor,
		"pageSize":   pageSize,
		"reverse":    reverse,
		"modelIdx":   indexStateLabel(exists, active),
		"modelAddrs": strings.Join(modelWindow, ","),
		"bases": c.describeCandidateVerdicts(maxTicket, ledger, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, filter, map[string]struct{}{assetIndexCanonical: {}}, func(ls oracle.LedgerState) []string {
			return assetWindow(ls, base, precision, cursor, pageSize, reverse)
		}),
	}
	if gotResults {
		serverAddrs := make([]string, len(serverAccts))
		for i, a := range serverAccts {
			serverAddrs[i] = a.GetAddress()
		}
		details["rows"] = len(serverAccts)
		details["serverAddrs"] = strings.Join(serverAddrs, ",")
		details["contentDiag"] = c.assetContentDiags(maxTicket, ledger, base, precision, cursor, pageSize, reverse, serverAccts)
	} else {
		details["error"] = err.Error()
	}

	details["foldDiag"] = c.foldDiag(maxTicket)

	assert.Unreachable("singleton_driver_model: asset-index account query outside model", details)
}

// describeAccountContentDiff renders the first content divergence between a
// base's view of addr and the server's enriched row — the diagnostic for a
// finding whose page ADDRESSES match a candidate base while a row's content
// does not. Empty when the row matches.
func describeAccountContentDiff(ls oracle.LedgerState, addr string, serverAcct *commonpb.Account) string {
	modelMeta := ls.AccountMetadata(addr)
	serverMeta := serverAcct.GetMetadata()

	for k, v := range modelMeta {
		sv, ok := serverMeta[k]
		if !ok {
			return fmt.Sprintf("%s meta[%s] model=%s server=<absent>", addr, k, oracle.MetaValueString(v))
		}

		if oracle.MetaValueString(sv) != oracle.MetaValueString(v) {
			return fmt.Sprintf("%s meta[%s] model=%s server=%s", addr, k, oracle.MetaValueString(v), oracle.MetaValueString(sv))
		}
	}

	for k, sv := range serverMeta {
		if _, ok := modelMeta[k]; !ok {
			return fmt.Sprintf("%s meta[%s] model=<absent> server=%s", addr, k, oracle.MetaValueString(sv))
		}
	}

	model := map[assetColor]oracle.VolumePair{}
	for k, vp := range ls.Volumes().All() {
		if k.Address == addr {
			model[assetColor{Asset: k.Asset, Color: k.Color}] = vp
		}
	}

	seen := map[assetColor]bool{}
	for _, av := range serverAcct.GetVolumes() {
		key := assetColor{Asset: av.GetAsset(), Color: av.GetColor()}
		seen[key] = true

		vp, ok := model[key]
		if !ok {
			return fmt.Sprintf("%s volumes[%s] model=<absent> server=in:%s,out:%s", addr, key, av.GetVolumes().GetInput().DecimalString(), av.GetVolumes().GetOutput().DecimalString())
		}

		if vp.Input.Dec() != av.GetVolumes().GetInput().DecimalString() || vp.Output.Dec() != av.GetVolumes().GetOutput().DecimalString() {
			return fmt.Sprintf("%s volumes[%s] model=in:%s,out:%s server=in:%s,out:%s", addr, key, vp.Input.Dec(), vp.Output.Dec(), av.GetVolumes().GetInput().DecimalString(), av.GetVolumes().GetOutput().DecimalString())
		}
	}

	for key, vp := range model {
		if !seen[key] {
			return fmt.Sprintf("%s volumes[%s] model=in:%s,out:%s server=<absent>", addr, key, vp.Input.Dec(), vp.Output.Dec())
		}
	}

	return ""
}

// assetContentDiags collects, across the candidate bases whose asset window
// equals the server page address-for-address, the distinct first content
// divergences (capped) — pinpointing WHICH row and field failed a page whose
// membership was explainable. Empty when no base reproduces the addresses. Acquires c.mu.
func (c *Checker) assetContentDiags(maxTicket uint64, ledger, assetBase string, precision uint32, cursor string, pageSize int, reverse bool, serverAccts []*commonpb.Account) string {
	var diags []string

	c.mu.Lock()
	defer c.mu.Unlock()

	c.candidateBases(maxTicket, func(cand oracle.GlobalState) bool {
		ls := cand.Ledger(ledger)

		w := assetWindow(ls, assetBase, precision, cursor, pageSize, reverse)
		if len(w) != len(serverAccts) {
			return false
		}

		for i := range w {
			if w[i] != serverAccts[i].GetAddress() {
				return false
			}
		}

		for i, a := range serverAccts {
			if d := describeAccountContentDiff(ls, w[i], a); d != "" {
				if len(diags) < 3 && !slices.Contains(diags, d) {
					diags = append(diags, d)
				}

				break
			}
		}

		return false
	})

	return strings.Join(diags, " ; ")
}

// foldDiag walks the enumeration's raw material — the ordered pending prefix
// from modelState, then each in-flight bulk on the fully-folded state — and
// reports every bulk the model REFUSES to apply. A refused pending bulk blocks
// the whole prefix behind it (candidateBases only advances pending through a
// successful Apply), so one such refusal explains a server effect no candidate
// base contains. Empty when everything folds. Acquires c.mu.
func (c *Checker) foldDiag(maxTicket uint64) string {
	var parts []string

	c.mu.Lock()
	defer c.mu.Unlock()

	base := c.modelState
	blocked := false

	for i, pe := range c.pending {
		if pe.obs.ticket > maxTicket {
			break
		}

		res := base.Apply(pe.obs.bulk)
		if !res.OK {
			parts = append(parts, fmt.Sprintf("pending[%d] minSeq=%d kinds=%s meta=%s refused=%q",
				i, pe.minSeq, requestKinds(pe.obs.bulk), bulkMeta(pe.obs.bulk), res.Reason))
			blocked = true

			break
		}

		base = res.State
	}

	if !blocked {
		for t, b := range c.inflight {
			if t > maxTicket {
				continue
			}

			if res := base.Apply(b); !res.OK {
				parts = append(parts, fmt.Sprintf("inflight[t=%d] kinds=%s meta=%s refused=%q",
					t, requestKinds(b), bulkMeta(b), res.Reason))
				if len(parts) >= 4 {
					break
				}
			}
		}
	}

	return strings.Join(parts, " ; ")
}

// --- index-op generation -------------------------------------------------

// createIndexReq / dropIndexReq wrap an IndexID as a CreateIndex / DropIndex
// Apply request. Both are idempotent on the server (a duplicate create on a
// present index is a no-op, a drop of an absent index a no-op — no
// AlreadyExists / NotFound), so the model applies them as always-OK.
func createIndexReq(ledger string, id *commonpb.IndexID) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_CreateIndex{
		CreateIndex: &servicepb.CreateIndexRequest{Ledger: ledger, Id: id},
	}}
}

func dropIndexReq(ledger string, id *commonpb.IndexID) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_DropIndex{
		DropIndex: &servicepb.DropIndexRequest{Ledger: ledger, Id: id},
	}}
}

// ledgerIndexPool is every index the workload churns on one ledger: the
// builtins plus one metadata index per declared field of both indexable
// targets, so metadata index lifecycles churn alongside the builtins.
func ledgerIndexPool(ls oracle.LedgerState) []workloadIndex {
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

	return all
}

// absentIndexes is the subset of pool the ledger does not hold.
func absentIndexes(ls oracle.LedgerState, pool []workloadIndex) []workloadIndex {
	var absent []workloadIndex
	for _, candidate := range pool {
		if exists, _ := ls.IndexState(candidate.canonical); !exists {
			absent = append(absent, candidate)
		}
	}

	return absent
}

// hasIndexGap reports whether the ledger is missing any index the workload
// churns. generateIndexOp names the gap it fills; this only decides whether one
// is worth looking for, so it stops at the first.
func hasIndexGap(ls oracle.LedgerState) bool {
	for _, candidate := range ledgerIndexPool(ls) {
		if exists, _ := ls.IndexState(candidate.canonical); !exists {
			return true
		}
	}

	return false
}

// rollIndexOp: nominally 1-in-8 a bulk is an index create/drop rather than ledger
// traffic. A ledger with missing indexes uses nominal weight 1/3 instead,
// prioritizing index construction after creation. Hegel controls actual rates;
// coverage probes must establish whether each index was exercised.
func rollIndexOp(src *generation.Source, ls oracle.LedgerState) bool {
	if hasIndexGap(ls) {
		return oneIn(src, 3)
	}

	return oneIn(src, 8)
}

// generateIndexOp picks one workload index; creates it when the ledger lacks
// it, else occasionally drops it (so the lifecycle keeps cycling) and otherwise
// leaves it in place for queries to validate against. With nominal weight 1/16 it
// probes CreateIndex on an UNDECLARED metadata field — rejected with
// METADATA_FIELD_NOT_IN_SCHEMA, which the model predicts identically. Reads
// committed state only.
func generateIndexOp(src *generation.Source, g oracle.GlobalState, ledger string) *servicepb.Request {
	if oneIn(src, 16) {
		return createIndexReq(ledger, indexes.MetadataID(
			generation.Choice(src, []commonpb.TargetType{
				commonpb.TargetType_TARGET_TYPE_ACCOUNT,
				commonpb.TargetType_TARGET_TYPE_TRANSACTION,
			}), "undeclared-"+metaKey(src)))
	}

	ls := g.Ledger(ledger)
	all := ledgerIndexPool(ls)

	// Prefer filling an absent index so index-gated queries can run. The
	// fallback selects from every (ledger, index) pair through Hegel, allowing
	// drops as well; neither branch promises an execution frequency.
	absent := absentIndexes(ls, all)
	if len(absent) > 0 && !oneIn(src, 4) {
		gap := absent[src.Intn(len(absent))]

		return createIndexReq(ledger, gap.id)
	}

	pick := all[src.Intn(len(all))]

	exists, _ := ls.IndexState(pick.canonical)
	if !exists {
		return createIndexReq(ledger, pick.id)
	}

	// A dropped index is rebuilt from scratch, and queries needing it are gated
	// until every replica reports it ready, so a high drop rate leaves the
	// indexed query surface mostly unserved.
	if oneIn(src, 8) {
		return dropIndexReq(ledger, pick.id)
	}

	return nil
}

// --- readiness poller ----------------------------------------------------

// trackedIndexes snapshots the (ledger → canonical → create frontier) set the
// model currently holds, so the poller can query each one's per-replica
// readiness without holding mu across the network round-trips. The frontier is
// part of the snapshot: it names the incarnation the poll is about, and the
// apply step refuses the verdict if it moved (a drop+recreate reused the
// canonical while the RPCs were in flight).
func (c *Checker) trackedIndexes() map[string]map[string]uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	out := map[string]map[string]uint64{}
	for _, ledger := range liveLedgerNames(c.modelState, c.ledgerNamesSnapshot()) {
		for canon := range c.modelState.Ledger(ledger).Indexes().All() {
			if out[ledger] == nil {
				out[ledger] = map[string]uint64{}
			}

			out[ledger][canon] = c.indexCreateSeq[ledger][canon]
		}
	}

	return out
}

// applyIndexReadiness folds one poll's per-canonical verdicts into the model.
// canons is the poll's snapshot (canonical → create frontier), readyAll the
// all-replicas verdict gathered against it. Each verdict is bound to the
// incarnation it sampled: a moved create frontier means a drop+recreate reused
// the canonical while the RPCs were in flight, and an all-replicas-ready
// snapshot of the dead incarnation must not promote its successor — skip both
// directions, the poll says nothing about the current entry. A ready verdict
// promotes only once the operations ticketed before it have finished (see
// indexPromotion); a not-ready one demotes at once. Caller holds c.mu.
func (c *Checker) applyIndexReadiness(ledger string, canons map[string]uint64, readyAll map[string]bool) {
	for canon, createSeq := range canons {
		exists, wasActive := c.modelState.Ledger(ledger).IndexState(canon)
		if !exists {
			continue // dropped between the snapshot and now
		}

		if c.indexCreateSeq[ledger][canon] != createSeq {
			continue // recreated between the snapshot and now
		}

		if !readyAll[canon] {
			delete(c.indexPromotions[ledger], canon)
			c.modelState.SetIndexAmbiguous(ledger, canon)
			if wasActive {
				// Coverage: a replica reported the index not-ready again (node
				// down / restored node rebuilding), demoting it back to ambiguous.
				assert.Reachable("singleton_driver_model: index demoted to ambiguous", internal.Details{"ledger": ledger, "index": canon})
			}

			continue
		}

		if wasActive {
			continue
		}

		p, ok := c.indexPromotions[ledger][canon]
		if !ok || p.createSeq != createSeq {
			p = indexPromotion{createSeq: createSeq, confirmedAt: c.ticketSeq.Load()}
			if c.indexPromotions[ledger] == nil {
				c.indexPromotions[ledger] = map[string]indexPromotion{}
			}
			c.indexPromotions[ledger][canon] = p
		}

		if minTicket, empty := c.earliestOutstanding(); !empty && minTicket <= p.confirmedAt {
			// Coverage: an index confirmed ready waited for a read that may
			// have been served by a replica still building it.
			assert.Reachable("singleton_driver_model: index promotion deferred behind an earlier operation", internal.Details{"ledger": ledger, "index": canon})

			continue
		}

		delete(c.indexPromotions[ledger], canon)
		c.modelState.SetIndexActive(ledger, canon)
		// Coverage: the poller confirmed the index READY on every replica
		// and promoted it — after which its queries must return results.
		assert.Reachable("singleton_driver_model: index promoted to active", internal.Details{"ledger": ledger, "index": canon})
	}
}

// demoteAllIndexes flips every tracked index back to ambiguous and drops every
// pending promotion. Called around a restore cycle: the restored node rebuilds
// its read-store from the log, so its indexes re-enter BUILDING (CurrentVersion
// 0) until the backfill catches up — the model must tolerate a not-ready
// rejection again until the poller reconfirms readiness. Demotion only widens
// tolerance, so it can never cause a finding.
func (c *Checker) demoteAllIndexes() {
	c.mu.Lock()
	defer c.mu.Unlock()

	clear(c.indexPromotions)

	for _, ledger := range c.ledgerNamesSnapshot() {
		for canon := range c.modelState.Ledger(ledger).Indexes().All() {
			c.modelState.SetIndexAmbiguous(ledger, canon)
		}
	}
}

// runIndexReadinessPoller reconciles each tracked index's active flag against the
// cluster on a jittered interval until ctx ends. Because queries hit any replica
// through the round-robin client, an index is active only when every reachable
// replica reports CurrentVersion>0 for it; a single not-ready (or unreachable)
// replica demotes it to ambiguous, where a not-ready rejection is tolerated.
func runIndexReadinessPoller(ctx context.Context, c *Checker, conns internal.PerNodeConns, interval time.Duration) {
	for {
		var jitter time.Duration
		runGeneration(func(src *generation.Source) { jitter = time.Duration(src.Int63n(int64(interval/2) + 1)) })
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval + jitter):
		}

		reconcileIndexes(ctx, c, conns)
	}
}

// indexStatusViolation names what is internally inconsistent about an index
// status, or "" when nothing is. lag is derived from the other two counters in
// the same response (controller GetIndexStatus), so it is an exact identity —
// the only relation between them that holds, since the indexed sequence and the
// log sequence are read from two different snapshots and either may lead.
func indexStatusViolation(resp *servicepb.GetIndexStatusResponse) string {
	lastIndexed, lastLog := resp.GetLastIndexedSequence(), resp.GetLastLogSequence()

	want := uint64(0)
	if lastLog > lastIndexed {
		want = lastLog - lastIndexed
	}

	if resp.GetLag() != want {
		return "lag is not the distance between the log and the index"
	}

	return ""
}

// reconcileIndexes polls every replica's GetIndexStatus for each ledger holding a
// tracked index and promotes/demotes each index by whether every replica reports
// it live. A replica that is unreachable this tick counts as not-ready, so a
// transient node down demotes rather than freezing a stale active flag.
func reconcileIndexes(ctx context.Context, c *Checker, conns internal.PerNodeConns) {
	for ledger, canons := range c.trackedIndexes() {
		// readyAll starts true and is cleared for any canonical a replica reports
		// missing, not-yet-live, or that we could not read at all.
		readyAll := make(map[string]bool, len(canons))
		for canon := range canons {
			readyAll[canon] = true
		}

		// Per-node observations for retype-window closure: the node's fold
		// cursor and each index's in-flight rewrite target. nodeOK marks the
		// nodes actually sampled this tick — an unreachable node makes no
		// progress, in either phase.
		nodeOK := make([]bool, len(conns))
		nodeLastIndexed := make([]uint64, len(conns))
		nodePending := make([]map[string]uint32, len(conns))

		for i, pc := range conns {
			// Stale consistency: the question is "is THIS replica's index
			// ready", so the answer must be locally attributable. The default
			// linearizable read forwards exactly when the node is syncing —
			// crediting a rebuilding follower with the leader's ready state.
			// Bounded per node: a replica that is down must read as not-ready
			// this tick, not stall the whole poll until the next one.
			pollCtx, cancel := context.WithTimeout(internal.WithStaleConsistency(ctx), indexPollInterval)
			resp, err := pc.Bucket.GetIndexStatus(pollCtx, &servicepb.GetIndexStatusRequest{Ledger: ledger})
			cancel()
			if err != nil {
				for canon := range canons {
					readyAll[canon] = false
				}

				continue
			}

			if violation := indexStatusViolation(resp); violation != "" {
				assert.Unreachable("singleton_driver_model: index status is not self-consistent", internal.Details{
					"ledger":        ledger,
					"node":          pc.NodeID,
					"violation":     violation,
					"lastIndexed":   resp.GetLastIndexedSequence(),
					"lastLog":       resp.GetLastLogSequence(),
					"lag":           resp.GetLag(),
					"indexFileSize": resp.GetIndexFileSize(),
				})
			}

			if resp.GetIndexFileSize() > 0 {
				// Coverage: a replica reported the size of a read index it has
				// actually written.
				assert.Reachable("singleton_driver_model: index status reported a materialised index file", internal.Details{"ledger": ledger})
			}

			nodeOK[i] = true
			nodeLastIndexed[i] = resp.GetLastIndexedSequence()
			nodePending[i] = make(map[string]uint32, len(resp.GetIndexes()))

			version := make(map[string]uint32, len(resp.GetIndexes()))
			for _, e := range resp.GetIndexes() {
				canon := indexes.Canonical(e.GetIndex().GetId())
				version[canon] = e.GetCurrentVersion()
				nodePending[i][canon] = e.GetPendingVersion()
			}

			for canon, createSeq := range canons {
				// A node proves it is reporting on THIS incarnation only once
				// its indexer folded past the create: below that, a non-zero
				// version describes the previous same-canonical incarnation
				// (dropped and recreated), whose readiness must not transfer.
				if version[canon] == 0 || resp.GetLastIndexedSequence() < createSeq {
					readyAll[canon] = false
				}
			}
		}

		c.mu.Lock()
		c.applyIndexReadiness(ledger, canons, readyAll)

		// Retype-window closure, two-phase per node (see retypeObservation):
		// a node is armed once a poll proves this retype's log folded, and
		// confirmed only by a LATER poll with no rewrite pending. Closing on a
		// single poll would race the fold — pending may read 0 before the
		// bump this retype is about to apply.
		for key, obs := range c.retypeObs {
			if obs.ledger != ledger {
				continue
			}

			if _, open := c.modelState.Ledger(ledger).RetypeWindow(obs.canonical); !open {
				delete(c.retypeObs, key) // window died with its index

				continue
			}

			confirmed := 0
			for i := range conns {
				switch {
				case obs.pendClear[i]:
					confirmed++
				case !nodeOK[i]:
				case !obs.foldSeen[i]:
					if nodeLastIndexed[i] >= obs.openSeq {
						obs.foldSeen[i] = true
					}
				default:
					// Presence is part of the proof: an index this node's
					// response does not list at all (e.g. temporarily hidden
					// while its config rebuilds) reads as pending==0 through
					// the map's zero value, and closing on that would end the
					// window with the replica still serving the old encoding.
					if p, listed := nodePending[i][obs.canonical]; listed && p == 0 {
						obs.pendClear[i] = true
						confirmed++
					}
				}
			}

			if confirmed == len(conns) && obs.confirmedAt == 0 {
				obs.confirmedAt = c.ticketSeq.Load()
			}

			// The switch is proven everywhere, but reads dispatched before the
			// confirmation may still hold pre-switch snapshots; the window
			// outlives them so their old-typed answers stay legal.
			if obs.confirmedAt != 0 {
				if minTicket, empty := c.earliestOutstanding(); empty || minTicket > obs.confirmedAt {
					c.modelState.CloseRetypeWindow(ledger, obs.canonical)
					delete(c.retypeObs, key)
					assert.Reachable("singleton_driver_model: retype window closed", internal.Details{
						"ledger": ledger, "index": obs.canonical,
					})
				}
			}
		}
		c.mu.Unlock()
	}
}

// --- indexed transaction-query validation ----------------------------------

// validateIndexedTransactionQuery validates a ListTransactions query whose
// filter carries index-backed tx leaves. needed holds the canonical IndexIDs
// the compiler must find READY. The legal outcomes per candidate base:
//
//   - a result set is legal iff the base holds every needed index (ambiguous or
//     active) and the page is a legal window over the base's rows
//     (txWindowMatches);
//   - a not-ready rejection (FailedPrecondition) is legal iff some needed index
//     is not active on the base (absent, ambiguous, or never built).
//
// Any other error code is a finding, as are rows without every needed index and
// a rejection when every needed index is active on every base.
func (c *Checker) validateIndexedTransactionQuery(maxTicket uint64, ledger string, filter *commonpb.QueryFilter, needed map[string]struct{}, afterID uint64, pageSize int, reverse bool, serverTxs []*commonpb.Transaction, next string, err error) {
	errKind, ok := classifyIndexedQueryError(err)
	if !ok {
		assert.Unreachable("singleton_driver_model: indexed transaction query returned unexpected error", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"error":  err.Error(),
		})

		return
	}

	rejectedIndex := rejectedIndexLabel(err)
	matched := c.matchesModel(maxTicket, "TXQUERY-IDX", func(cand oracle.GlobalState) bool {
		ls, live := liveLedgerState(cand, ledger)
		if !live {
			return false
		}

		return indexedQueryOutcomeLegal(ls, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, filter, needed, errKind, rejectedIndex, func(ls oracle.LedgerState) bool {
			return txWindowMatches(ls, filter, afterID, pageSize, reverse, serverTxs, next)
		})
	})

	c.noteQueryCoverage(ledger, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, filter, needed,
		matched && errKind == indexedErrNone, len(serverTxs))

	if matched {
		switch errKind {
		case indexedErrNone:
			assert.Reachable("singleton_driver_model: indexed transaction query served results", internal.Details{"ledger": ledger})
		case indexedErrCompilation:
			assert.Reachable("singleton_driver_model: kind-mismatched field query rejected on transactions", internal.Details{"ledger": ledger})
		default:
			assert.Reachable("singleton_driver_model: indexed transaction query gated", internal.Details{"ledger": ledger})
		}

		return
	}

	c.mu.Lock()
	modelLS := c.modelState.Ledger(ledger)
	idxStates := make([]string, 0, len(needed))
	for canon := range needed {
		idxStates = append(idxStates, canon+"="+indexStateLabelFull(modelLS, canon))
	}
	modelWindow := transactionWindow(modelLS, filter, afterID, pageSize, reverse)
	c.mu.Unlock()

	details := internal.Details{
		"ledger":   ledger,
		"filter":   describeFilter(filter),
		"afterId":  afterID,
		"pageSize": pageSize,
		"reverse":  reverse,
		"modelIdx": strings.Join(idxStates, " "),
		"modelIds": joinUint64(modelWindow),
		"bases": c.describeCandidateVerdicts(maxTicket, ledger, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, filter, needed, func(ls oracle.LedgerState) []string {
			ids := transactionWindow(ls, filter, afterID, pageSize, reverse)
			out := make([]string, len(ids))
			for i, id := range ids {
				out[i] = strconv.FormatUint(id, 10)
			}

			return out
		}),
	}
	if err == nil {
		serverIds := make([]uint64, len(serverTxs))
		for i, t := range serverTxs {
			serverIds[i] = t.GetId()
		}
		details["rows"] = len(serverTxs)
		details["serverIds"] = joinUint64(serverIds)
	} else {
		details["error"] = err.Error()
	}

	if err == nil {
		inModel := map[uint64]bool{}
		for _, id := range modelWindow {
			inModel[id] = true
		}

		var surplus []string
		for _, t := range serverTxs {
			if id := t.GetId(); !inModel[id] {
				surplus = append(surplus, strconv.FormatUint(id, 10)+"{"+c.modelTxMetaDump(ledger, id)+"}")
			}
		}

		details["surplusModelMeta"] = strings.Join(surplus, " ; ")
	}

	assert.Unreachable("singleton_driver_model: indexed transaction query outside model", details)
}

// describeCandidateVerdicts re-enumerates a failed observation's candidate
// bases and renders the DISTINCT verdicts (capped): the needed-index states,
// each open retype window's type views, and the model window head under each
// view — the context a finding needs to distinguish a server-side divergence
// (no base explains the response) from an envelope gap (the explaining base
// was never enumerated). Deduped on the rendered verdict, because enumeration
// order front-loads near-identical bases and a first-N cap would hide the
// interesting ones. Acquires c.mu.
func (c *Checker) describeCandidateVerdicts(maxTicket uint64, ledger string, target commonpb.QueryTarget, filter *commonpb.QueryFilter, needed map[string]struct{}, window func(oracle.LedgerState) []string) string {
	const maxDistinct = 8

	c.mu.Lock()
	defer c.mu.Unlock()

	tt := commonpb.TargetType_TARGET_TYPE_ACCOUNT
	if target == commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS {
		tt = commonpb.TargetType_TARGET_TYPE_TRANSACTION
	}

	head := func(w []string) string {
		if len(w) > 6 {
			w = append(w[:6:6], "…")
		}

		return strings.Join(w, ",")
	}

	var parts []string

	seen := map[string]bool{}
	n := 0
	c.candidateBases(maxTicket, func(cand oracle.GlobalState) bool {
		n++

		ls := cand.Ledger(ledger)
		idx := make([]string, 0, len(needed))
		for canon := range needed {
			idx = append(idx, canon+"="+indexStateLabelFull(ls, canon))
		}
		sort.Strings(idx)

		views := []string{"w=" + head(window(ls))}
		for _, r := range windowedFieldRefs(ls, target, filter) {
			for _, ot := range r.types {
				old := ls.WithDeclaredType(tt, r.key, ot)
				views = append(views, fmt.Sprintf("w[%s@%d]=%s", r.key, ot, head(window(old))))
			}
		}

		verdict := fmt.Sprintf("{%s|%s}", strings.Join(idx, " "), strings.Join(views, " "))
		if !seen[verdict] && len(seen) < maxDistinct {
			seen[verdict] = true
			parts = append(parts, verdict)
		}

		return false
	})

	return fmt.Sprintf("%d bases, %d distinct: %s", n, len(parts), strings.Join(parts, " ; "))
}

// rejectedIndexLabel preserves the index identity carried by a documented
// readiness refusal. The reason match prevents an unrelated detail from
// granting the retype-window exception.
func rejectedIndexLabel(err error) string {
	if !isIndexNotFound(err) && !isIndexNotReady(err) {
		return ""
	}
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok &&
			(info.GetReason() == "INDEX_NOT_FOUND" || info.GetReason() == "INDEX_BUILDING") {
			return info.GetMetadata()["index"]
		}
	}

	return ""
}

// metadataCanonical is the canonical IndexID of the per-(target, key) metadata
// index serving Field conditions on the given query target.
func metadataCanonical(target commonpb.QueryTarget, key string) string {
	tt := commonpb.TargetType_TARGET_TYPE_ACCOUNT
	if target == commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS {
		tt = commonpb.TargetType_TARGET_TYPE_TRANSACTION
	}

	return indexes.Canonical(indexes.MetadataID(tt, key))
}

// indexedQueryOutcomeLegal is the shared per-candidate verdict for a query
// whose filter needs indexes. Per Field leaf the compiler checks
// schema → requireIndexReady → kind coercion, but across a multi-leaf tree
// the surfaced error follows the compiler's walk order, which the model does
// not pin down. So:
//
//   - a FailedPrecondition (index not found / not ready) is legal iff some
//     needed index is not active on the base;
//   - a FILTER_COMPILATION rejection (InvalidArgument) is legal iff the filter
//     carries a kind-mismatched Field leaf under the base's declared types —
//     regardless of the other leaves' index states: when a mismatched leaf and
//     an absent index coexist (e.g. or(field:absent, field:mismatched)),
//     whichever leaf the walk reaches first decides which honest rejection
//     surfaces, and both are legal;
//   - results are legal iff there is no kind mismatch, every needed index
//     exists, and the window matches (windowMatches).
//
// A retype of an indexed key opens a serving window (EN-1724): the schema
// flips at commit, but each replica keeps serving the index under its current
// version's bound type until that rewrite's atomic switch — and a CHAIN of
// retypes walks the replica through every intermediate binding, so the window
// accumulates a SET of possible serving types. A query during the window is
// legal under the current declared type or any accumulated one — each as a
// WHOLE window, since one query is served from one snapshot of one replica —
// and the flip is per-index, so a filter touching several windowed keys may
// see any combination. The verdict enumerates those assignments over the
// existing single-view legality and accepts any.
func indexedQueryOutcomeLegal(
	ls oracle.LedgerState,
	target commonpb.QueryTarget,
	filter *commonpb.QueryFilter,
	needed map[string]struct{},
	errKind indexedErrKind,
	rejectedIndex string,
	windowMatches func(oracle.LedgerState) bool,
) bool {
	refs := windowedFieldRefs(ls, target, filter)

	// While any referenced key's window is open, a switch may just have
	// landed above the query's pin, in which case the server honestly
	// refuses the read (pin below the promoted version's activation
	// sequence) instead of serving it — the same not-ready class a building
	// index produces.
	// Attribute the refusal to the windowed index through the server's
	// ErrorInfo metadata. A sibling index being active must still make its
	// own refusal a finding, even when this filter also touches a retype.
	if errKind == indexedErrNotReady {
		targetName := commonpb.TargetHumanName(target)
		for _, ref := range refs {
			if rejectedIndex == fmt.Sprintf("metadata[%q] on %s", ref.key, targetName) {
				return true
			}
		}
	}

	tt := commonpb.TargetType_TARGET_TYPE_ACCOUNT
	if target == commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS {
		tt = commonpb.TargetType_TARGET_TYPE_TRANSACTION
	}

	// Cross-product over the per-key choices: the current declared type
	// (choice 0) or any type the window accumulated. Capped: a filter
	// referencing this many windowed keys and chained types is beyond anything
	// the generator produces; enumerating further would only burn the checker.
	const maxViews = 256

	views := 0

	var enumerate func(view oracle.LedgerState, i int) bool
	enumerate = func(view oracle.LedgerState, i int) bool {
		if i == len(refs) {
			views++

			return indexedQueryOutcomeLegalUnder(view, target, filter, needed, errKind, windowMatches)
		}

		if enumerate(view, i+1) {
			return true
		}

		for _, t := range refs[i].types {
			if views >= maxViews {
				return false
			}

			if enumerate(view.WithDeclaredType(tt, refs[i].key, t), i+1) {
				return true
			}
		}

		return false
	}

	return enumerate(ls, 0)
}

// windowedFieldRefs collects the filter's distinct metadata keys whose index
// has an open retype window on this base, with the accumulated types each
// window may still serve.
func windowedFieldRefs(ls oracle.LedgerState, target commonpb.QueryTarget, f *commonpb.QueryFilter) []windowedRef {
	seen := map[string]bool{}

	var out []windowedRef

	visitLeaves(f, func(leaf *commonpb.QueryFilter) {
		x, ok := leaf.GetFilter().(*commonpb.QueryFilter_Field)
		if !ok {
			return
		}

		key := x.Field.GetField().GetMetadata()
		if seen[key] {
			return
		}

		seen[key] = true
		if oldTypes, open := ls.RetypeWindow(metadataCanonical(target, key)); open {
			out = append(out, windowedRef{key: key, types: oldTypes})
		}
	})

	return out
}

type windowedRef struct {
	key   string
	types []commonpb.MetadataType
}

func indexedQueryOutcomeLegalUnder(
	ls oracle.LedgerState,
	target commonpb.QueryTarget,
	filter *commonpb.QueryFilter,
	needed map[string]struct{},
	errKind indexedErrKind,
	windowMatches func(oracle.LedgerState) bool,
) bool {
	switch errKind {
	case indexedErrNotReady:
		for canon := range needed {
			if exists, active := ls.IndexState(canon); !exists || !active {
				return true
			}
		}

		return false
	case indexedErrCompilation:
		return fieldKindMismatch(ls, filter, target)
	default: // results
		if fieldKindMismatch(ls, filter, target) {
			return false
		}
		for canon := range needed {
			if exists, _ := ls.IndexState(canon); !exists {
				return false
			}
		}

		return windowMatches(ls)
	}
}

// indexedErrKind classifies the observed outcome of an index-backed query.
type indexedErrKind int

const (
	indexedErrNone indexedErrKind = iota
	indexedErrNotReady
	indexedErrCompilation
)

// classifyIndexedQueryError buckets err for indexedQueryOutcomeLegal; ok=false
// means the code is not part of the indexed-query surface at all (a finding).
func classifyIndexedQueryError(err error) (indexedErrKind, bool) {
	switch {
	case err == nil:
		return indexedErrNone, true
	case isIndexNotFound(err):
		// ErrIndexNotFound: the filter needs an index no replica holds. The
		// reason is required — an unrelated FailedPrecondition explained away
		// as a missing index would hide a server regression.
		return indexedErrNotReady, true
	case isIndexNotReady(err):
		// ErrIndexBuilding rides codes.Unavailable so SDK retry predicates
		// retry it; the reason is what identifies it as the not-ready class.
		return indexedErrNotReady, true
	case status.Code(err) == codes.InvalidArgument && internal.HasErrorReason(err, "FILTER_COMPILATION_ERROR"):
		return indexedErrCompilation, true
	default:
		return indexedErrNone, false
	}
}

// validateIndexedAccountQuery is the accounts twin of
// validateIndexedTransactionQuery: same needed-set lifecycle gating, with the
// ordered account window (accountWindow + accountMatches) as the result check.
func (c *Checker) validateIndexedAccountQuery(maxTicket uint64, ledger string, filter *commonpb.QueryFilter, needed map[string]struct{}, cursor string, pageSize int, reverse bool, serverAccts []*commonpb.Account, next string, err error) {
	errKind, ok := classifyIndexedQueryError(err)
	if !ok {
		assert.Unreachable("singleton_driver_model: indexed account query returned unexpected error", internal.Details{
			"ledger": ledger,
			"filter": describeFilter(filter),
			"error":  err.Error(),
		})

		return
	}

	rejectedIndex := rejectedIndexLabel(err)
	matched := c.matchesModel(maxTicket, "AQUERY-IDX", func(cand oracle.GlobalState) bool {
		ls, live := liveLedgerState(cand, ledger)
		if !live {
			return false
		}

		return indexedQueryOutcomeLegal(ls, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, filter, needed, errKind, rejectedIndex, func(ls oracle.LedgerState) bool {
			return accountPageMatches(ls, filter, cursor, pageSize, reverse, serverAccts, next)
		})
	})

	c.noteQueryCoverage(ledger, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, filter, needed,
		matched && errKind == indexedErrNone, len(serverAccts))

	if matched {
		switch errKind {
		case indexedErrNone:
			assert.Reachable("singleton_driver_model: indexed account query served results", internal.Details{"ledger": ledger})
			if anyLeaf(filter, func(leaf *commonpb.QueryFilter) bool { return leaf.GetAccountHasAsset() != nil }) {
				// Coverage: a has-asset leaf composed with other arms matched the model.
				assert.Reachable("singleton_driver_model: has-asset under a combinator served results", internal.Details{"ledger": ledger})
			}
			if len(serverAccts) > 0 && filterHasBalanceLeaf(filter) && filter.GetAccountBalance() == nil {
				// Coverage: a balance leaf composed with other arms selected verified rows.
				assert.Reachable("singleton_driver_model: balance predicate under a combinator served rows", internal.Details{"ledger": ledger})
			}
			if len(serverAccts) > 0 && filterHasColoredBalanceLeaf(filter) {
				// Coverage: an explicit-color balance predicate selected verified rows.
				assert.Reachable("singleton_driver_model: explicit-color balance predicate served rows", internal.Details{"ledger": ledger})
			}
		case indexedErrCompilation:
			assert.Reachable("singleton_driver_model: kind-mismatched field query rejected on accounts", internal.Details{"ledger": ledger})
		default:
			assert.Reachable("singleton_driver_model: indexed account query gated", internal.Details{"ledger": ledger})
		}

		return
	}

	c.mu.Lock()
	modelLS := c.modelState.Ledger(ledger)
	idxStates := make([]string, 0, len(needed))
	for canon := range needed {
		idxStates = append(idxStates, canon+"="+indexStateLabelFull(modelLS, canon))
	}
	modelWindow := accountWindow(modelLS, filter, cursor, pageSize, reverse)
	c.mu.Unlock()

	details := internal.Details{
		"ledger":     ledger,
		"filter":     describeFilter(filter),
		"cursor":     cursor,
		"pageSize":   pageSize,
		"reverse":    reverse,
		"modelIdx":   strings.Join(idxStates, " "),
		"modelAddrs": strings.Join(modelWindow, ","),
		"bases": c.describeCandidateVerdicts(maxTicket, ledger, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, filter, needed, func(ls oracle.LedgerState) []string {
			return accountWindow(ls, filter, cursor, pageSize, reverse)
		}),
	}
	if err == nil {
		serverAddrs := make([]string, len(serverAccts))
		for i, a := range serverAccts {
			serverAddrs[i] = a.GetAddress()
		}
		details["rows"] = len(serverAccts)
		details["serverAddrs"] = strings.Join(serverAddrs, ",")
	} else {
		details["error"] = err.Error()
	}

	if err == nil {
		inModel := map[string]bool{}
		for _, a := range modelWindow {
			inModel[a] = true
		}

		var surplus []string
		for _, a := range serverAccts {
			if addr := a.GetAddress(); !inModel[addr] {
				surplus = append(surplus, addr+"{"+c.modelAccountMetaDump(ledger, addr)+"}")
			}
		}

		details["surplusModelMeta"] = strings.Join(surplus, " ; ")
	}

	assert.Unreachable("singleton_driver_model: indexed account query outside model", details)
}
