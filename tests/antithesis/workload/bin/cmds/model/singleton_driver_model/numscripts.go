package main

import (
	"errors"
	"fmt"
	"maps"
	"math/big"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/pkg/semver"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/numscriptgen"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// Numscript generation. Scripts come from numscriptgen over the model's own
// address pool, so they read and move the balances the rest of the workload
// builds. Like every other generator here, nothing is expected of a script:
// the oracle runs it and decides what the server owes.

// numscriptNames is the library's name pool: small, so saves pile versions onto
// the same names and collide on existing ones.
var numscriptNames = []string{"ns0", "ns1", "ns2", "ns3", "ns4"}

// scriptCatalog remembers, per script text, what the generator produced it
// from — its runtime vars and the accounts it was drawn over — so a later
// reference to a saved version gets vars that fit the program. It only shapes
// requests; validation reads the stored script from the model.
var scriptCatalog = struct {
	sync.Mutex

	byText map[string]catalogEntry
}{byText: map[string]catalogEntry{}}

type catalogEntry struct {
	vars     map[string]string
	accounts []string
}

const scriptCatalogCap = 1024

func rememberScript(text string, vars map[string]string, accounts []string) {
	scriptCatalog.Lock()
	defer scriptCatalog.Unlock()

	if len(scriptCatalog.byText) >= scriptCatalogCap {
		clear(scriptCatalog.byText)
	}

	scriptCatalog.byText[text] = catalogEntry{vars: vars, accounts: accounts}
}

func recallScript(text string) (catalogEntry, bool) {
	scriptCatalog.Lock()
	defer scriptCatalog.Unlock()

	e, ok := scriptCatalog.byText[text]

	return e, ok
}

// scriptAccounts draws the addresses a script's pool accounts stand for.
// Repeats alias two pool accounts onto one address.
func scriptAccounts(src *generation.Source) []string {
	out := make([]string, 15)
	for i := range out {
		out[i] = poolAddress(src)
	}

	return out
}

func rollNumscriptBulk(src *generation.Source) bool {
	return oneIn(src, 8)
}

// generateNumscriptBulk builds a single-ledger bulk around the library or a
// script: an inline script, a save, a reference to a saved version, or a
// malformed create.
func generateNumscriptBulk(src *generation.Source, g oracle.GlobalState, ledger string) []*servicepb.Request {
	ls := g.Ledger(ledger)

	switch generation.Choice(src, indexPool(11)) {
	case 0, 1, 2, 3:
		gen, accounts := generateScript(src)
		create := maybeExecute(src, scriptedCreate(src, ledger, inlineScript(src, gen), accounts))

		return append(seedScriptInputs(src, ledger, ls, gen), maybeAddSkippableReason(src, ls, create))
	case 4, 5:
		if req := referenceCreate(src, ledger, ls); req != nil {
			return []*servicepb.Request{maybeAddSkippableReason(src, ls, maybeExecute(src, req))}
		}

		return nil
	case 6:
		return []*servicepb.Request{saveNumscript(src, ledger, ls)}
	case 7:
		save := saveNumscript(src, ledger, ls)
		r := save.GetSaveNumscript()
		ref := &servicepb.ScriptReference{Name: r.GetName(), Version: "latest"}
		if oneIn(src, 2) {
			ref.Version = r.GetVersion()
		}

		if e, ok := recallScript(r.GetContent()); ok {
			ref.Vars = e.vars
		}

		return []*servicepb.Request{save, maybeExecute(src, scriptedCreate(src, ledger, ref, nil))}
	case 8:
		return []*servicepb.Request{maybeAddSkippableReason(src, ls, metadataOnlyExecute(src, ledger))}
	default:
		return []*servicepb.Request{malformedScriptCreate(src, ledger)}
	}
}

// scriptRand seeds the script generator from one Hegel draw, so a replay
// regenerates the same script.
func scriptRand(src *generation.Source) *rand.Rand {
	return rand.New(rand.NewSource(src.Int63())) //nolint:gosec // test generator
}

func generateScript(src *generation.Source) (numscriptgen.Generated, []string) {
	accounts := scriptAccounts(src)
	gen := numscriptgen.GenerateFor(scriptRand(src), accounts)
	rememberScript(gen.Script, gen.Vars, accounts)

	return gen, accounts
}

// inlineScript wraps a generated program as a create's inline script, rarely
// broken: truncated text, a dropped var, or a var bound to garbage.
func inlineScript(src *generation.Source, gen numscriptgen.Generated) *commonpb.Script {
	script := &commonpb.Script{Plain: gen.Script, Vars: maps.Clone(gen.Vars)}
	if oneIn(src, 16) {
		mutateScript(src, script)
	}

	return script
}

func mutateScript(src *generation.Source, script *commonpb.Script) {
	names := slices.Sorted(maps.Keys(script.GetVars()))

	switch generation.Choice(src, indexPool(3)) {
	case 0:
		if plain := script.GetPlain(); len(plain) > 1 {
			script.Plain = plain[:1+scriptRand(src).Uint64()%uint64(len(plain)-1)] // #nosec G115 -- the branch guarantees len(plain) > 1.
		}
	case 1:
		if len(names) > 0 {
			delete(script.GetVars(), generation.Choice(src, names))
		}
	default:
		if len(names) > 0 {
			script.Vars[generation.Choice(src, names)] = generation.Choice(src, []string{"", "?!", "-1", "@world", "USD/2"})
		}
	}
}

// seedScriptInputs is the bulk prefix that moves the ledger toward the starting
// state the generator built the script for: one forced create moving each
// (account, asset) balance to its preset value against world, then the preset
// account metadata. Balances are read from a published snapshot, so concurrent
// bulks can leave them off target — the script then just runs on other inputs.
// A quarter of scripts run on the ledger as it stands.
func seedScriptInputs(src *generation.Source, ledger string, ls oracle.LedgerState, gen numscriptgen.Generated) []*servicepb.Request {
	if oneIn(src, 4) {
		return nil
	}

	var reqs []*servicepb.Request

	keys := slices.SortedFunc(maps.Keys(gen.Balances), func(a, b numscriptgen.BalanceKey) int {
		return strings.Compare(a.Account+"\x00"+a.Asset, b.Account+"\x00"+b.Asset)
	})

	var postings []*commonpb.Posting
	for _, k := range keys {
		vp, _ := ls.Volumes().Get(oracle.VolumeKey{Address: k.Account, Asset: k.Asset})
		current := new(big.Int).Sub(vp.Input.ToBig(), vp.Output.ToBig())
		delta := new(big.Int).Sub(gen.Balances[k], current)

		var amount uint256.Int
		switch delta.Sign() {
		case 1:
			if amount.SetFromBig(delta) {
				continue
			}

			postings = append(postings, commonpb.NewPosting("world", k.Account, k.Asset, amount.ToBig()))
		case -1:
			if amount.SetFromBig(new(big.Int).Neg(delta)) {
				continue
			}

			postings = append(postings, commonpb.NewPosting(k.Account, "world", k.Asset, amount.ToBig()))
		}
	}

	if len(postings) > 0 {
		reqs = append(reqs, applyCreate(ledger, &servicepb.CreateTransactionPayload{
			Postings:  postings,
			Reference: txRef(),
			Force:     true,
		}))
	}

	byAccount := map[string]map[string]*commonpb.MetadataValue{}
	for k, v := range gen.Metadata {
		if byAccount[k.Account] == nil {
			byAccount[k.Account] = map[string]*commonpb.MetadataValue{}
		}

		byAccount[k.Account][k.Key] = commonpb.NewStringValue(v)
	}

	for _, addr := range slices.Sorted(maps.Keys(byAccount)) {
		reqs = append(reqs, accountMetadataRequest(ledger, addr, byAccount[addr]))
	}

	return reqs
}

func accountMetadataRequest(ledger, addr string, md map[string]*commonpb.MetadataValue) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: ledger,
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{
			AddMetadata: &commonpb.SaveMetadataCommand{Target: accountTarget(addr), Metadata: md},
		}},
	}}}
}

// scriptedCreate wraps a script (a *commonpb.Script or a reference) in a create
// shaped like the ordinary ones. Caller metadata sometimes reuses the keys
// scripts write (k0..k4), so the caller-wins merge is exercised.
func scriptedCreate(src *generation.Source, ledger string, script any, accounts []string) *servicepb.Request {
	payload := &servicepb.CreateTransactionPayload{
		Reference: txRef(),
		Force:     oneIn(src, 8),
	}

	switch s := script.(type) {
	case *commonpb.Script:
		payload.Script = s
	case *servicepb.ScriptReference:
		payload.ScriptReference = s
	}

	if oneIn(src, 4) {
		payload.Metadata = scriptMetaMap(src)
	}

	if oneIn(src, 2) {
		payload.Timestamp = &commonpb.Timestamp{Data: 1 + scriptRand(src).Uint64()%1_500_000_000_000_000}
	}

	if len(accounts) > 0 && oneIn(src, 8) {
		payload.AccountMetadata = map[string]*commonpb.MetadataMap{
			generation.Choice(src, accounts): {Values: scriptMetaMap(src)},
		}
	}

	return applyCreate(ledger, payload)
}

// maybeExecute sends a quarter of scripted creates as ExecuteNumscript, which
// runs the same script with no postings and no force.
func maybeExecute(src *generation.Source, req *servicepb.Request) *servicepb.Request {
	ct := req.GetApply().GetAction().GetCreateTransaction()
	if ct == nil || len(ct.GetPostings()) > 0 || !oneIn(src, 4) {
		return req
	}

	return applyExecute(req.GetApply().GetLedger(), &servicepb.ExecuteNumscriptPayload{
		Script:          ct.GetScript(),
		ScriptReference: ct.GetScriptReference(),
		Timestamp:       ct.GetTimestamp(),
		Metadata:        ct.GetMetadata(),
		AccountMetadata: ct.GetAccountMetadata(),
		Reference:       ct.GetReference(),
	})
}

// metadataOnlyExecute runs a script that writes account metadata and moves no
// money. Sometimes it also sets transaction metadata or carries a reference,
// both refused on that path, names no script, or names a script and a
// reference at once.
func metadataOnlyExecute(src *generation.Source, ledger string) *servicepb.Request {
	accounts := scriptAccounts(src)[:1+src.Intn(3)]

	var body strings.Builder
	body.WriteString("vars {\n")
	vars := map[string]string{}
	for i, account := range accounts {
		fmt.Fprintf(&body, "\taccount $a%d\n", i)
		vars[fmt.Sprintf("a%d", i)] = account
	}
	body.WriteString("}\n")
	for i := range accounts {
		fmt.Fprintf(&body, "set_account_meta($a%d, \"k%d\", \"script\")\n", i, src.Intn(5))
	}
	if oneIn(src, 8) {
		body.WriteString("set_tx_meta(\"t\", \"script\")\n")
	}

	ex := &servicepb.ExecuteNumscriptPayload{Script: &commonpb.Script{Plain: body.String(), Vars: vars}}
	if oneIn(src, 4) {
		ex.AccountMetadata = map[string]*commonpb.MetadataMap{generation.Choice(src, accounts): {Values: scriptMetaMap(src)}}
	}
	if oneIn(src, 8) {
		ex.Metadata = scriptMetaMap(src)
	}
	if oneIn(src, 8) {
		ex.Reference = txRef()
	}

	switch {
	case oneIn(src, 16):
		ex.Script = &commonpb.Script{}
	case oneIn(src, 16):
		ex.ScriptReference = &servicepb.ScriptReference{Name: generation.Choice(src, numscriptNames), Version: "latest"}
	}

	return applyExecute(ledger, ex)
}

func applyExecute(ledger string, payload *servicepb.ExecuteNumscriptPayload) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: ledger,
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_ExecuteNumscript{ExecuteNumscript: payload}},
	}}}
}

func scriptMetaMap(src *generation.Source) map[string]*commonpb.MetadataValue {
	md := randomMetaMap(src)
	md[fmt.Sprintf("k%d", src.Intn(5))] = commonpb.NewStringValue("caller")

	return md
}

// referenceCreate runs a library script: usually the latest or an exact stored
// version of a name the ledger has, sometimes an unknown version or a partial
// selector (refused at admission). Vars are the ones the text was generated
// with, half the time redrawn.
func referenceCreate(src *generation.Source, ledger string, ls oracle.LedgerState) *servicepb.Request {
	name := generation.Choice(src, numscriptNames)
	versions := storedVersions(ls, name)

	selector := "latest"
	switch {
	case oneIn(src, 16):
		selector = generation.Choice(src, []string{"1", "1.2", "9.9.9", ""})
	case len(versions) > 0 && oneIn(src, 3):
		selector = generation.Choice(src, versions)
	}

	resolved := selector
	if selector == "latest" {
		resolved = ls.NumscriptLatest(name)
	}

	ref := &servicepb.ScriptReference{Name: name, Version: selector}

	var accounts []string
	if content, ok := ls.NumscriptContent(name, resolved); ok {
		if e, ok := recallScript(content); ok {
			accounts = e.accounts
			ref.Vars = e.vars
			if oneIn(src, 2) {
				ref.Vars = numscriptgen.RerollVars(scriptRand(src), e.vars, e.accounts)
			}
		}
	}

	return scriptedCreate(src, ledger, ref, accounts)
}

func storedVersions(ls oracle.LedgerState, name string) []string {
	var out []string
	for k := range ls.Numscripts() {
		if k.Name == name {
			out = append(out, k.Version)
		}
	}

	sort.Strings(out)

	return out
}

// saveNumscript saves a version of a pool name: usually the next one past the
// latest, else an out-of-order or an existing one (VERSION_ALREADY_EXISTS), and
// rarely a malformed version, an empty or garbled content, a bad name, or a
// description over the length limit or carrying a control character.
func saveNumscript(src *generation.Source, ledger string, ls oracle.LedgerState) *servicepb.Request {
	name := generation.Choice(src, numscriptNames)
	if oneIn(src, 32) {
		name = generation.Choice(src, []string{"", "bad\x01name", strings.Repeat("n", 300)})
	}

	gen, _ := generateScript(src)
	content := gen.Script
	switch {
	case oneIn(src, 24):
		content = ""
	case oneIn(src, 12):
		script := &commonpb.Script{Plain: content}
		mutateScript(src, script)
		content = script.GetPlain()
	}

	return &servicepb.Request{Type: &servicepb.Request_SaveNumscript{SaveNumscript: &servicepb.SaveNumscriptRequest{
		Ledger:      ledger,
		Name:        name,
		Version:     saveVersion(src, ls, name),
		Content:     content,
		Description: numscriptDescription(src),
	}}}
}

// numscriptDescription is usually empty or a short line, sometimes multi-line
// (newline and tab are allowed), at the 1024-byte limit, or one of the invalid
// forms: one byte over the limit, a C0 control, DEL, or a C1 control.
func numscriptDescription(src *generation.Source) string {
	switch src.Intn(16) {
	case 0, 1, 2, 3, 4, 5, 6:
		return ""
	case 7, 8, 9:
		return generation.Choice(src, []string{"fee split", "payout", "Répartition"})
	case 10:
		return "line one\n\tline two"
	case 11:
		return strings.Repeat("d", 1024)
	case 12:
		return strings.Repeat("d", 1025)
	case 13:
		return "bad\x01description"
	case 14:
		return "bad\x7fdescription"
	default:
		return "bad\u0085description"
	}
}

func saveVersion(src *generation.Source, ls oracle.LedgerState, name string) string {
	versions := storedVersions(ls, name)

	switch generation.Choice(src, indexPool(12)) {
	case 0:
		return generation.Choice(src, []string{"1.0", "v1.0.0", "", "latest", "1.0.0-rc.1"})
	case 1, 2:
		if len(versions) > 0 {
			return generation.Choice(src, versions)
		}
	case 3, 4:
		return fmt.Sprintf("%d.%d.%d", scriptRand(src).Uint64()%3, scriptRand(src).Uint64()%4, scriptRand(src).Uint64()%4)
	}

	latest, err := semver.Parse(ls.NumscriptLatest(name))
	if err != nil {
		return "1.0.0"
	}

	switch generation.Choice(src, indexPool(3)) {
	case 0:
		return fmt.Sprintf("%d.0.0", latest.Major+1)
	case 1:
		return fmt.Sprintf("%d.%d.0", latest.Major, latest.Minor+1)
	default:
		return fmt.Sprintf("%d.%d.%d", latest.Major, latest.Minor, latest.Patch+1)
	}
}

// malformedScriptCreate is a create whose content sources collide or are
// missing: a script with postings, a script with a reference, or a nameless
// reference with or without postings.
func malformedScriptCreate(src *generation.Source, ledger string) *servicepb.Request {
	gen, _ := generateScript(src)
	posting := commonpb.NewPosting("world", poolAddress(src), "USD/2", big.NewInt(1))

	payload := &servicepb.CreateTransactionPayload{Reference: txRef()}
	switch generation.Choice(src, indexPool(4)) {
	case 0:
		payload.Script = &commonpb.Script{Plain: gen.Script, Vars: gen.Vars}
		payload.Postings = []*commonpb.Posting{posting}
	case 1:
		payload.Script = &commonpb.Script{Plain: gen.Script, Vars: gen.Vars}
		payload.ScriptReference = &servicepb.ScriptReference{Name: generation.Choice(src, numscriptNames), Version: "latest"}
	case 2:
		payload.ScriptReference = &servicepb.ScriptReference{}
	default:
		payload.ScriptReference = &servicepb.ScriptReference{}
		payload.Postings = []*commonpb.Posting{posting}
	}

	return applyCreate(ledger, payload)
}

// validateSavedNumscriptLog holds a committed save's top-level log to the
// library entry the model stored; the server stamps CreatedAt.
func validateSavedNumscriptLog(expected *commonpb.NumscriptInfo, payload *commonpb.LogPayload) error {
	if expected == nil {
		return nil
	}

	got := payload.GetSavedNumscript().GetInfo()
	if got == nil || got.GetCreatedAt() == nil {
		return errors.New("saved numscript log missing or undated")
	}

	if got.GetName() != expected.GetName() || got.GetVersion() != expected.GetVersion() ||
		got.GetContent() != expected.GetContent() || got.GetLedger() != expected.GetLedger() ||
		got.GetDescription() != expected.GetDescription() {
		return fmt.Errorf("saved numscript log %s@%s on %s does not match the save of %s@%s on %s",
			got.GetName(), got.GetVersion(), got.GetLedger(), expected.GetName(), expected.GetVersion(), expected.GetLedger())
	}

	return nil
}

// scriptText is the script a create runs in g, for diagnostics.
func scriptText(g oracle.GlobalState, req *servicepb.Request) string {
	ct := oracle.CreateOf(req)
	if ref := ct.GetScriptReference(); ref != nil {
		ls := g.Ledger(req.GetApply().GetLedger())
		version := ref.GetVersion()
		if version == "latest" {
			version = ls.NumscriptLatest(ref.GetName())
		}

		content, _ := ls.NumscriptContent(ref.GetName(), version)

		return content
	}

	return ct.GetScript().GetPlain()
}

func scriptVars(ct *servicepb.CreateTransactionPayload) map[string]string {
	if ref := ct.GetScriptReference(); ref != nil {
		return ref.GetVars()
	}

	return ct.GetScript().GetVars()
}

// noteScriptCommit is the coverage of a validated scripted create.
func noteScriptCommit(bulk oracle.Bulk, i int, ct *servicepb.CreateTransactionPayload, order oracle.OrderResult) {
	if !oracle.IsScripted(ct) {
		return
	}

	if ref := ct.GetScriptReference(); ref != nil {
		assert.Reachable("singleton_driver_model: library script committed", internal.Details{"version": ref.GetVersion()})

		savedEarlier := slices.ContainsFunc(bulk.Requests[:i], func(req *servicepb.Request) bool {
			return req.GetSaveNumscript().GetName() == ref.GetName()
		})
		if savedEarlier {
			assert.Reachable("singleton_driver_model: script saved and run in one bulk", internal.Details{})
		}
	} else {
		assert.Reachable("singleton_driver_model: inline script committed", internal.Details{"force": ct.GetForce()})
	}

	if len(order.AccountMetadata) > len(ct.GetAccountMetadata()) {
		assert.Reachable("singleton_driver_model: script set account metadata", internal.Details{})
	}
}
