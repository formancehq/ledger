package oracle

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strings"
	"sync"

	"github.com/holiman/uint256"

	numscript "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	ledgernumscript "github.com/formancehq/ledger/v3/internal/domain/processing/numscript"
	"github.com/formancehq/ledger/v3/internal/pkg/semver"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// The model runs scripts on numscript's tree-walking interpreter while the
// server runs the compiled VM, so every committed script is a differential
// check of the two engines. Everything around the run — reference resolution,
// admission's classification of failures, the FSM's conversion of the result —
// mirrors the server step for step.

// NumscriptKey identifies one stored library version.
type NumscriptKey struct {
	Name    string
	Version string
}

type numscriptKeyComparer struct{}

func (numscriptKeyComparer) Compare(a, b NumscriptKey) int {
	if c := strings.Compare(a.Name, b.Name); c != 0 {
		return c
	}

	return strings.Compare(a.Version, b.Version)
}

func numscriptTerm(k NumscriptKey, content string) Digest {
	t := newTerm("NS")
	t.str(k.Name, k.Version, content)

	return t.sum()
}

func numscriptDescriptionTerm(k NumscriptKey, description string) Digest {
	t := newTerm("NSD")
	t.str(k.Name, k.Version, description)

	return t.sum()
}

// maxForceBalance is what every balance read returns under force
// (numscript.MaxForceBalance on the server).
var maxForceBalance = new(big.Int).Lsh(big.NewInt(1), 256)

// NumscriptLatest returns the greatest stored semver of name, or "" when the
// library holds no version of it.
func (s LedgerState) NumscriptLatest(name string) string {
	var (
		best    semver.Version
		bestRaw string
	)

	for k := range s.numscripts.From(NumscriptKey{Name: name}) {
		if k.Name != name {
			break
		}

		v, err := semver.Parse(k.Version)
		if err != nil {
			continue
		}

		if bestRaw == "" || v.Compare(best) > 0 {
			best, bestRaw = v, k.Version
		}
	}

	return bestRaw
}

// NumscriptContent returns the stored content of one exact version.
func (s LedgerState) NumscriptContent(name, version string) (string, bool) {
	return s.numscripts.Get(NumscriptKey{Name: name, Version: version})
}

// NumscriptDescription returns the description saved with one exact version.
func (s LedgerState) NumscriptDescription(name, version string) string {
	description, _ := s.numscriptDescriptions.Get(NumscriptKey{Name: name, Version: version})

	return description
}

// Numscripts returns every stored library version.
func (s LedgerState) Numscripts() map[NumscriptKey]string {
	out := maps.Collect(s.numscripts.All())

	return out
}

// savePayloadReason is the part of processSaveNumscript that runs before the
// ledger is loaded: name, content, description, parse, then version syntax.
// Empty when the payload is valid.
func savePayloadReason(req *servicepb.SaveNumscriptRequest) string {
	if err := domain.ValidateNumscriptName(req.GetName()); err != nil {
		return err.Reason()
	}

	if req.GetContent() == "" {
		return domain.ErrNumscriptContentRequired.Reason()
	}

	if reason := descriptionReason(req.GetDescription()); reason != "" {
		return reason
	}

	if parsed := parseScript(req.GetContent()); parsed.parseErr {
		return domain.ErrReasonNumscriptParseError
	}

	if _, err := semver.Parse(req.GetVersion()); err != nil {
		return domain.ErrReasonNumscriptInvalidVersion
	}

	return ""
}

// applySaveNumscript mirrors processSaveNumscript: the payload checks, then
// immutability of the version.
func (s *LedgerState) applySaveNumscript(req *servicepb.SaveNumscriptRequest) OrderResult {
	if reason := savePayloadReason(req); reason != "" {
		return OrderResult{Reason: reason}
	}

	key := NumscriptKey{Name: req.GetName(), Version: req.GetVersion()}
	if s.numscripts.Has(key) {
		return OrderResult{Reason: domain.ErrReasonNumscriptVersionAlreadyExists}
	}

	s.numscripts = s.numscripts.Set(key, req.GetContent())
	if req.GetDescription() != "" {
		s.numscriptDescriptions = s.numscriptDescriptions.Set(key, req.GetDescription())
	}

	return OrderResult{OK: true, SavedNumscript: &commonpb.NumscriptInfo{
		Name:        req.GetName(),
		Content:     req.GetContent(),
		Version:     req.GetVersion(),
		Ledger:      req.GetLedger(),
		Description: req.GetDescription(),
	}}
}

// descriptionReason holds a numscript description to the documented contract:
// at most 1024 bytes, and no control character other than newline and tab
// (C0, DEL and C1 are refused).
func descriptionReason(description string) string {
	if len(description) > 1024 {
		return domain.ErrNumscriptDescriptionTooLong.Reason()
	}

	for _, r := range description {
		control := r < 0x20 || (r >= 0x7f && r <= 0x9f)
		if control && r != '\n' && r != '\t' {
			return domain.ErrNumscriptDescriptionInvalidChar.Reason()
		}
	}

	return ""
}

// parsedScript is one script text's parse and compile, which depend on the text
// alone and are shared by every order and every candidate base carrying it.
type parsedScript struct {
	result   numscript.ParseResult
	parseErr bool

	compileOnce sync.Once
	encoder     numscript.VarsEncoder
	program     numscript.CompiledProgram
	compileErr  error
}

const parsedScriptCacheCap = 4096

var (
	parsedScriptsMu sync.Mutex
	parsedScripts   = map[string]*parsedScript{}
)

func parseScript(text string) *parsedScript {
	parsedScriptsMu.Lock()
	defer parsedScriptsMu.Unlock()

	if p, ok := parsedScripts[text]; ok {
		return p
	}

	if len(parsedScripts) >= parsedScriptCacheCap {
		clear(parsedScripts)
	}

	result := numscript.Parse(text)
	p := &parsedScript{result: result, parseErr: len(result.GetParsingErrors()) > 0}
	parsedScripts[text] = p

	return p
}

func (p *parsedScript) compileSource() error {
	p.compileOnce.Do(func() {
		p.encoder, p.program, p.compileErr = ledgernumscript.CompileForLedger(p.result)
	})

	return p.compileErr
}

// compile caches the program and binds the order's variables independently.
func (p *parsedScript) compile(vars map[string]string) (numscript.Vars, numscript.CompiledProgram, error) {
	if err := p.compileSource(); err != nil {
		return numscript.Vars{}, p.program, err
	}

	encoded, err := p.encoder.Encode(vars)

	return encoded, p.program, err
}

func compileFailureReason(err error) string {
	if _, missing := errors.AsType[numscript.CompilerMissingVariable](err); missing {
		return domain.ErrReasonNumscriptExecutionError
	}
	if denied, ok := errors.AsType[numscript.CompilerDeniedFeature](err); ok {
		switch denied.FlagName {
		case "experimental-asset-scaling":
			return domain.ErrNumscriptScalingUnsupported.Reason()
		case "experimental-scoped-function":
			return domain.ErrScopedBalanceUnsupported.Reason()
		}
	}

	return domain.ErrReasonNumscriptCompileError
}

// scriptStore serves the ledger's balances and account metadata to the
// interpreter through the same logical reads as the server, including preceding balance changes in the batch.
type scriptStore struct {
	s      *LedgerState
	deltas admissionDeltas
	force  bool
}

// admissionDeltas is the net balance change the batch's earlier orders leave on
// each volume, as admission tracks it (batchEffects.balanceDeltas): exact
// signed arithmetic, no floor and no overflow guard, so a balance read through
// it can be negative or exceed 2^256.
type admissionDeltas map[VolumeKey]*big.Int

func (d admissionDeltas) add(key VolumeKey, amount *big.Int) {
	if cur, ok := d[key]; ok {
		cur.Add(cur, amount)

		return
	}

	d[key] = new(big.Int).Set(amount)
}

// fold moves balances by postings: source down, destination up.
func (d admissionDeltas) fold(postings []*commonpb.Posting) {
	for _, p := range postings {
		amount := p.GetAmount().ToBigInt()
		d.add(VolumeKey{Address: p.GetSource(), Asset: p.GetAsset(), Color: p.GetColor()}, new(big.Int).Neg(amount))
		d.add(VolumeKey{Address: p.GetDestination(), Asset: p.GetAsset(), Color: p.GetColor()}, amount)
	}
}

func (st *scriptStore) GetBalances(_ context.Context, q numscript.BalanceQuery) (numscript.Balances, error) {
	out := make(numscript.Balances, 0, len(q))
	for _, item := range q {
		if item.Scope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}

		balance := new(big.Int).Set(maxForceBalance)
		if !st.force {
			key := VolumeKey{Address: item.Account, Asset: item.Asset, Color: item.Color}
			vp := st.s.vol(key)
			balance = new(big.Int).Sub(vp.Input.ToBig(), vp.Output.ToBig())
			if delta, ok := st.deltas[key]; ok {
				balance.Add(balance, delta)
			}
		}

		out = append(out, numscript.BalanceRow{
			Account: item.Account,
			Asset:   item.Asset,
			Color:   item.Color,
			Scope:   item.Scope,
			Amount:  balance,
		})
	}

	return out, nil
}

func (st *scriptStore) GetAccountsMetadata(_ context.Context, q numscript.MetadataQuery) (numscript.AccountsMetadata, error) {
	var out numscript.AccountsMetadata
	for _, item := range q {
		if item.Scope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}

		for _, key := range item.Keys {
			v, ok := st.s.metadata.Get(MetaKey{Address: item.Account, Key: key})
			if !ok {
				continue
			}

			out = append(out, numscript.AccountMetadataRow{
				Account: item.Account,
				Key:     key,
				Value:   commonpb.MetadataValueToString(v),
			})
		}
	}

	return out, nil
}

// GetBalance and GetMetadata expose the same model data to the preparation VM.
func (st *scriptStore) GetBalance(ctx context.Context, account, scope, asset, color string) (*big.Int, error) {
	rows, err := st.GetBalances(ctx, numscript.BalanceQuery{{Account: account, Scope: scope, Asset: asset, Color: color}})
	if err != nil {
		return nil, err
	}

	return rows[0].Amount, nil
}

func (st *scriptStore) GetMetadata(ctx context.Context, account, scope, key string) (string, bool, error) {
	rows, err := st.GetAccountsMetadata(ctx, numscript.MetadataQuery{{Account: account, Scope: scope, Keys: []string{key}}})
	if err != nil || len(rows) == 0 {
		return "", false, err
	}

	return rows[0].Value, true, nil
}

// saveOverlay is admission's in-batch view of the saves ahead of an order
// (bulkOverlay.recordNumscriptSave): every save is recorded, valid or not, its
// content shadowing the stored one, and the per-name latest is the first saved
// version until a strictly greater semver follows.
type saveOverlay struct {
	entries map[NumscriptKey]string
	latest  map[string]string
}

func (o *saveOverlay) record(req *servicepb.SaveNumscriptRequest) {
	if o.entries == nil {
		o.entries, o.latest = map[NumscriptKey]string{}, map[string]string{}
	}

	o.entries[NumscriptKey{Name: req.GetName(), Version: req.GetVersion()}] = req.GetContent()

	if cur, ok := o.latest[req.GetName()]; ok && !greaterSemver(req.GetVersion(), cur) {
		return
	}

	o.latest[req.GetName()] = req.GetVersion()
}

// greaterSemver reports whether a is a strictly greater full semver than b; an
// unparsable b loses to any valid a.
func greaterSemver(a, b string) bool {
	av, aerr := semver.Parse(a)
	if aerr != nil {
		return false
	}

	bv, berr := semver.Parse(b)
	if berr != nil {
		return true
	}

	return av.Compare(bv) > 0
}

// scriptOf returns the script a create runs and the library version its
// reference resolves to ("" for an inline script or a missing reference). ok is
// false for a postings create. ov is admission's view of the batch's earlier
// saves; nil in the FSM, which reads the library as committed so far.
func (s *LedgerState) scriptOf(ct *servicepb.CreateTransactionPayload, ov *saveOverlay) (text string, vars map[string]string, version string, reason string, ok bool) {
	if ref := ct.GetScriptReference(); ref != nil && ref.GetName() != "" {
		name := ref.GetName()

		version = ref.GetVersion()
		if version == "latest" {
			version = s.NumscriptLatest(name)
			if ov != nil {
				if pending, ok := ov.latest[name]; ok && !greaterSemver(version, pending) {
					version = pending
				}
			}

			if version == "" {
				return "", nil, "", domain.ErrReasonNumscriptNotFound, true
			}
		}

		content, found := s.NumscriptContent(name, version)
		if ov != nil {
			if pending, ok := ov.entries[NumscriptKey{Name: name, Version: version}]; ok {
				content, found = pending, true
			}
		}

		if !found {
			return "", nil, "", domain.ErrReasonNumscriptNotFound, true
		}

		return content, ref.GetVars(), version, "", true
	}

	if script := ct.GetScript(); script.GetPlain() != "" {
		return script.GetPlain(), script.GetVars(), "", "", true
	}

	return "", nil, "", "", false
}

// skipsOnReference reports whether the FSM can skip the order on its
// transaction reference: a create that carries one and whitelists
// TRANSACTION_REFERENCE_CONFLICT.
func skipsOnReference(req *servicepb.Request) bool {
	apply := req.GetApply()

	return CreateOf(req).GetReference() != "" &&
		slices.Contains(apply.GetSkippableReasons(), domain.ReasonCode(domain.ErrReasonTransactionReferenceConflict))
}

// IsScripted reports whether a create runs a script, inline or by reference.
func IsScripted(ct *servicepb.CreateTransactionPayload) bool {
	return ct.GetScriptReference() != nil || ct.GetScript().GetPlain() != ""
}

// scriptPlan records a static planning verdict and the selected library version.
type scriptPlan struct {
	reason  string
	version string
}

// planScript models static validation before the VM can read business state.
func (s *LedgerState) planScript(ct *servicepb.CreateTransactionPayload, ov *saveOverlay) scriptPlan {
	text, vars, version, _, _ := s.scriptOf(ct, ov)

	parsed := parseScript(text)
	if parsed.parseErr {
		return scriptPlan{reason: domain.ErrReasonNumscriptParseError, version: version}
	}

	_, _, compileErr := parsed.compile(vars)
	if compileErr != nil {
		return scriptPlan{reason: compileFailureReason(compileErr), version: version}
	}

	// VM business failures are evaluated at apply on the current inputs.
	return scriptPlan{version: version}
}

// replan is the FSM's verdict on an order admission forwarded with a planning
// failure, once its reference check passed: reproduce the compile verdict
// for the same selected version or return a retryable stale rejection. A
// changed library selector is stale before any re-planning.
func (s *LedgerState) replan(ct *servicepb.CreateTransactionPayload, admitted scriptPlan) string {
	_, _, version, missing, _ := s.scriptOf(ct, nil)
	if missing != "" || version != admitted.version {
		return domain.ErrStaleInputsResolution.Reason()
	}

	plan := s.planScript(ct, nil)
	if plan.reason != admitted.reason {
		return domain.ErrStaleInputsResolution.Reason()
	}

	return plan.reason
}

// scriptProduct is what a committed script hands processCreateTransaction.
type scriptProduct struct {
	postings    []*commonpb.Posting
	txMeta      map[string]*commonpb.MetadataValue
	accountMeta map[string]map[string]*commonpb.MetadataValue
}

// produceScript runs a scripted create against s and folds its postings into the
// volumes, mirroring numscriptPostingProducer.produce: the run, then per posting
// the scope, sign and width checks and the overflow-checked volume update, then
// the script's metadata validation.
func (s *LedgerState) produceScript(ct *servicepb.CreateTransactionPayload, touched map[VolumeKey]bool) (scriptProduct, map[VolumeKey]VolumePair, string) {
	return s.produceScriptWith(ct, nil, nil, touched, nil)
}

// produceScriptWith is produceScript resolving a reference through ov too. With
// deltas set it is admission's run: balances read through the batch's exact
// effects and the FSM's volume guards do not apply, since admission folds a
// script's postings whether or not the FSM would accept them.
func (s *LedgerState) produceScriptWith(ct *servicepb.CreateTransactionPayload, ov *saveOverlay, deltas admissionDeltas, touched map[VolumeKey]bool, inspect func(*scriptStore)) (scriptProduct, map[VolumeKey]VolumePair, string) {
	text, vars, _, reason, _ := s.scriptOf(ct, ov)
	if reason != "" {
		return scriptProduct{}, nil, reason
	}

	store := &scriptStore{s: s, deltas: deltas, force: ct.GetForce()}
	if inspect != nil {
		inspect(store)
	}

	result, runErr := parseScript(text).result.Run(context.Background(), vars, store)
	if runErr != nil {
		if _, ok := errors.AsType[numscript.MissingFundsErr](runErr); ok {
			return scriptProduct{}, nil, domain.ErrReasonInsufficientFunds
		}

		if isScriptError(runErr) {
			return scriptProduct{}, nil, domain.ErrReasonNumscriptExecutionError
		}

		if described, ok := errors.AsType[domain.SerializableError](runErr); ok {
			return scriptProduct{}, nil, described.Reason()
		}

		return scriptProduct{}, nil, domain.ErrReasonNumscriptRuntime
	}

	pcv := map[VolumeKey]VolumePair{}
	postings := make([]*commonpb.Posting, len(result.Postings))

	for i, p := range result.Postings {
		if p.SourceScope != "" || p.DestinationScope != "" {
			return scriptProduct{}, nil, domain.ErrScopedBalanceUnsupported.Reason()
		}

		if p.Amount.Sign() < 0 {
			return scriptProduct{}, nil, domain.ErrReasonNumscriptExecutionError
		}

		var amt uint256.Int
		if amt.SetFromBig(p.Amount) {
			return scriptProduct{}, nil, domain.ErrReasonNumscriptExecutionError
		}

		posting := &commonpb.Posting{
			Source:      p.Source,
			Destination: p.Destination,
			Amount:      commonpb.NewUint256(&amt),
			Asset:       p.Asset,
			Color:       p.Color,
		}
		postings[i] = posting

		// The interpreter decided funding; the FSM only guards the counters.
		if deltas != nil {
			continue
		}

		if _, reason := s.applyPostingsInto(pcv, []*commonpb.Posting{posting}, true, touched); reason != "" {
			return scriptProduct{}, nil, reason
		}
	}

	var accountMeta map[string]map[string]*commonpb.MetadataValue
	for _, row := range result.AccountsMetadata {
		if row.Scope != "" {
			return scriptProduct{}, nil, domain.ErrScopedBalanceUnsupported.Reason()
		}

		if err := domain.ValidateMetadataKey(row.Key); err != nil {
			return scriptProduct{}, nil, err.Reason()
		}

		if err := domain.ValidateMetadataString(row.Key, row.Value); err != nil {
			return scriptProduct{}, nil, err.Reason()
		}

		if accountMeta == nil {
			accountMeta = map[string]map[string]*commonpb.MetadataValue{}
		}

		if accountMeta[row.Account] == nil {
			accountMeta[row.Account] = map[string]*commonpb.MetadataValue{}
		}

		accountMeta[row.Account][row.Key] = commonpb.NewStringValue(row.Value)
	}

	var txMeta map[string]*commonpb.MetadataValue
	for _, key := range slices.Sorted(maps.Keys(result.Metadata)) {
		if err := domain.ValidateMetadataKey(key); err != nil {
			return scriptProduct{}, nil, err.Reason()
		}

		if err := domain.ValidateMetadataString(key, result.Metadata[key]); err != nil {
			return scriptProduct{}, nil, err.Reason()
		}

		if txMeta == nil {
			txMeta = map[string]*commonpb.MetadataValue{}
		}

		txMeta[key] = commonpb.NewStringValue(result.Metadata[key])
	}

	return scriptProduct{postings: postings, txMeta: txMeta, accountMeta: accountMeta}, pcv, ""
}

// validatePostingFields mirrors processCreateTransaction's validatePostings,
// which covers script-resolved addresses and assets.
func validatePostingFields(postings []*commonpb.Posting) string {
	for _, p := range postings {
		for _, err := range []domain.SerializableError{
			domain.ValidateAccountAddress(p.GetSource()),
			domain.ValidateAccountAddress(p.GetDestination()),
			domain.ValidateAsset(p.GetAsset()),
			domain.ValidateColor(p.GetColor()),
		} {
			if err != nil {
				return err.Reason()
			}
		}
	}

	return ""
}

// mergeScriptMetadata layers the caller's metadata over the script's: the caller
// wins every collision, for the transaction and per account alike.
func mergeScriptMetadata(ct *servicepb.CreateTransactionPayload, product scriptProduct) (map[string]*commonpb.MetadataValue, map[string]*commonpb.MetadataMap) {
	txMeta := ct.GetMetadata()
	if len(product.txMeta) > 0 {
		merged := maps.Clone(product.txMeta)
		maps.Copy(merged, ct.GetMetadata())
		txMeta = merged
	}

	var accountMeta map[string]*commonpb.MetadataMap
	for account, values := range product.accountMeta {
		if accountMeta == nil {
			accountMeta = map[string]*commonpb.MetadataMap{}
		}

		accountMeta[account] = &commonpb.MetadataMap{Values: maps.Clone(values)}
	}

	for account, mm := range ct.GetAccountMetadata() {
		if accountMeta == nil {
			accountMeta = map[string]*commonpb.MetadataMap{}
		}

		existing := accountMeta[account]
		if existing == nil {
			accountMeta[account] = &commonpb.MetadataMap{Values: maps.Clone(mm.GetValues())}

			continue
		}

		maps.Copy(existing.GetValues(), mm.GetValues())
	}

	return txMeta, accountMeta
}

// createContentReason mirrors admission's validateOrderContent: a create needs
// exactly one content source, and an executable reference names "latest" or a
// full semver.
func createContentReason(ct *servicepb.CreateTransactionPayload) string {
	if ct == nil {
		return ""
	}

	hasPostings := len(ct.GetPostings()) > 0
	hasInline := ct.GetScript().GetPlain() != ""
	refPresent := ct.GetScriptReference() != nil
	refValid := refPresent && ct.GetScriptReference().GetName() != ""

	switch {
	case hasPostings && (hasInline || refPresent):
		return domain.ErrPostingsAndScriptConflict.Reason()
	case !hasPostings && !hasInline && !refValid:
		return domain.ErrEmptyTransaction.Reason()
	}

	if refValid {
		if v := ct.GetScriptReference().GetVersion(); v != "latest" {
			if _, err := semver.Parse(v); err != nil {
				return domain.ErrReasonNumscriptInvalidVersion
			}
		}
	}

	return ""
}

// admitScripts runs admission's script pass over a bulk that passed the
// structural gates (resolveScriptsAndEnrichNeeds): each scripted create, in
// order, is resolved against the pre-batch state plus the effects of the
// orders before it, and either rejects the batch or is forwarded to fail in
// the FSM with PRELOAD_UNAVAILABLE. An order whose reference is missing is not
// resolved and contributes nothing.
//
// A create the FSM can skip on its reference is planned whatever admission
// predicts, and its planning failure is never refused: it is handed to the
// FSM, which skips the order or re-plans it. So is the planning failure of a
// library reference, whose content is stored state: the key may hold an
// outcome frozen while the version was missing. An order admission predicts
// the FSM will skip contributes nothing.
//
// The effects are admission's, not the FSM's: a create's postings, the account
// metadata it carries and its reference fold in whether or not the FSM would
// accept them; a script folds what its run produces, or nothing when the run
// fails; account metadata writes and deletes fold unconditionally; a revert
// folds its reversed postings when its target predates the batch. Orders on a
// deleted ledger are left to the FSM, which refuses them before any script.
// Admission is what the server decides about a bulk's scripts before it is
// proposed: a terminal reason, or the orders it forwards to fail in the FSM.
// The admitting node reads the state it has applied so far, so a verdict may
// be older than the state the FSM applies the bulk on.
type Admission struct {
	forwarded      map[int]bool
	replanned      map[int]scriptPlan
	latestVersions map[int]string
	// absent holds the orders whose library reference admission found
	// missing: nothing of their script was planned.
	absent map[int]bool
	reason string
}

// Key identifies the verdict, so equal verdicts reached on different bases
// collapse.
func (a Admission) Key() string {
	var key strings.Builder
	key.WriteString(a.reason + "|" + fmt.Sprint(slices.Sorted(maps.Keys(a.forwarded))))
	key.WriteString("|" + fmt.Sprint(slices.Sorted(maps.Keys(a.absent))))
	for _, i := range slices.Sorted(maps.Keys(a.replanned)) {
		fmt.Fprintf(&key, "|%d:%s:%s", i, a.replanned[i].reason, a.replanned[i].version)
	}

	for _, i := range slices.Sorted(maps.Keys(a.latestVersions)) {
		fmt.Fprintf(&key, "|latest:%d:%s", i, a.latestVersions[i])
	}

	return key.String()
}

// Admit runs the admission pass on g.
func (g GlobalState) Admit(bulk Bulk) Admission {
	return g.admitScripts(bulk, nil)
}

func staticScriptFailure(bulk Bulk) string {
	keyed := bulk.IdempotencyKey != "" || bulk.HasEphemeralIdempotencyKey
	for _, req := range bulk.Requests {
		if save := req.GetSaveNumscript(); save != nil {
			if save.GetContent() != "" {
				parsed := parseScript(save.GetContent())
				if !parsed.parseErr {
					if err := parsed.compileSource(); err != nil {
						return compileFailureReason(err)
					}
				}
			}

			continue
		}

		ct := CreateOf(req)
		script := ct.GetScript()
		if script.GetPlain() == "" || ct.GetScriptReference() != nil ||
			len(ct.GetPostings()) != 0 || (keyed && skipsOnReference(req)) {
			continue
		}
		parsed := parseScript(script.GetPlain())
		if parsed.parseErr {
			return domain.ErrReasonNumscriptParseError
		}
		if _, _, err := parsed.compile(script.GetVars()); err != nil {
			return compileFailureReason(err)
		}
	}

	return ""
}

func (g GlobalState) admitScripts(bulk Bulk, inspect func(*scriptStore)) (admission Admission) {
	if !slices.ContainsFunc(bulk.Requests, func(req *servicepb.Request) bool {
		return req.GetSaveNumscript() != nil || IsScripted(CreateOf(req))
	}) {
		return Admission{}
	}

	if reason := staticScriptFailure(bulk); reason != "" {
		return Admission{reason: reason}
	}

	scratch := g.clone()
	candidates := futureEphemeralCandidates(bulk.Requests)
	selected := map[string]map[string]bool{}
	overlays := map[string]*saveOverlay{}
	deltas := map[string]admissionDeltas{}
	for i, req := range bulk.Requests {
		name := LedgerOf(req)

		if save := req.GetSaveNumscript(); save != nil {
			if overlays[name] == nil {
				overlays[name] = &saveOverlay{}
			}

			overlays[name].record(save)

			continue
		}

		apply := req.GetApply()
		chart := chartRequest(req)
		if chart.GetAddAccountType() != nil || chart.GetRemoveAccountType() != nil {
			ls := scratch.Ledger(name)
			ls.applyOne(req, map[VolumeKey]bool{}, uint64(ls.txs.Len()))
			scratch.ledgers[name] = ls

			continue
		}
		if apply == nil {
			continue
		}

		ls, ok := scratch.ledgers[name]
		if !ok {
			ls = NewLedgerState()
		}

		if deltas[name] == nil {
			deltas[name] = admissionDeltas{}
		}

		beforeMetadata := ls.metadata
		skippable := func(reason string) bool {
			return slices.Contains(apply.GetSkippableReasons(), domain.ReasonCode(reason))
		}

		var scriptMetadata map[string]struct{}
		var postingTouches []*commonpb.Posting
		switch a := apply.GetAction().GetData().(type) {
		case *servicepb.LedgerAction_CreateTransaction, *servicepb.LedgerAction_ExecuteNumscript:
			ct := CreateOf(req)
			skipsOnReference := skipsOnReference(req)
			skipPredicted := skipsOnReference && ls.txByRef.Has(ct.GetReference())

			if IsScripted(ct) {
				// A missing reference is the FSM's to refuse; admission plans
				// nothing else for the order and binds the absence to it.
				if _, _, _, missing, _ := ls.scriptOf(ct, overlays[name]); missing != "" {
					if admission.absent == nil {
						admission.absent = map[int]bool{}
					}

					admission.absent[i] = true

					continue
				}

				plan := ls.planScript(ct, overlays[name])

				switch {
				case plan.reason == "":
				case skipPredicted || skipsOnReference || ct.GetScriptReference() != nil:
					if admission.replanned == nil {
						admission.replanned = map[int]scriptPlan{}
					}

					admission.replanned[i] = plan

					continue
				default:
					return Admission{reason: plan.reason}
				}

				if ct.GetScriptReference().GetVersion() == "latest" {
					if admission.latestVersions == nil {
						admission.latestVersions = map[int]string{}
					}
					admission.latestVersions[i] = plan.version
				}

				if skipPredicted {
					continue
				}

				var produced bool
				scriptMetadata, produced = ls.foldScriptEffects(ct, overlays[name], deltas[name], inspect)
				if !produced {
					continue
				}
			} else {
				if skipPredicted {
					continue
				}

				postingTouches = ct.GetPostings()
				deltas[name].fold(postingTouches)
			}

			for account, mm := range ct.GetAccountMetadata() {
				for key, val := range mm.GetValues() {
					ls.metadata = ls.metadata.Set(MetaKey{Address: account, Key: key}, val)
				}
			}

			if ref := ct.GetReference(); ref != "" {
				ls.txByRef = ls.txByRef.Set(ref, 0)
			}

		case *servicepb.LedgerAction_RevertTransaction:
			id := a.RevertTransaction.GetTransactionId()
			base := g.Ledger(name)
			if id == 0 || id > uint64(base.txs.Len()) {
				continue
			}

			orig := ls.txs.Get(int(id - 1))
			if orig.reverted && skippable(domain.ErrReasonTransactionAlreadyReverted) {
				continue
			}

			reversed := make([]*commonpb.Posting, len(orig.postings))
			for j, p := range orig.postings {
				reversed[j] = &commonpb.Posting{Source: p.GetDestination(), Destination: p.GetSource(), Amount: p.GetAmount(), Asset: p.GetAsset(), Color: p.GetColor()}
			}

			postingTouches = reversed
			deltas[name].fold(reversed)

			marked := *orig
			marked.reverted = true
			ls.txs = ls.txs.Set(int(id-1), &marked)

		case *servicepb.LedgerAction_AddMetadata:
			if acct := a.AddMetadata.GetTarget().GetAccount(); acct != nil {
				for key, val := range a.AddMetadata.GetMetadata() {
					ls.metadata = ls.metadata.Set(MetaKey{Address: acct.GetAddr(), Key: key}, val)
				}
			}

		case *servicepb.LedgerAction_DeleteMetadata:
			if acct := a.DeleteMetadata.GetTarget().GetAccount(); acct != nil {
				key := MetaKey{Address: acct.GetAddr(), Key: a.DeleteMetadata.GetKey()}
				if !ls.metadata.Has(key) && skippable(domain.ErrReasonMetadataNotFound) {
					continue
				}

				ls.metadata = ls.metadata.Delete(key)
			}
		}

		accounts := scriptMetadata
		if accounts == nil {
			accounts = map[string]struct{}{}
		}
		for account := range apply.GetAction().GetCreateTransaction().GetAccountMetadata() {
			accounts[account] = struct{}{}
		}
		if target := apply.GetAction().GetAddMetadata().GetTarget().GetAccount(); target != nil {
			accounts[target.GetAddr()] = struct{}{}
		}
		if target := apply.GetAction().GetDeleteMetadata().GetTarget().GetAccount(); target != nil {
			accounts[target.GetAddr()] = struct{}{}
		}
		for _, posting := range postingTouches {
			accounts[posting.GetSource()] = struct{}{}
			accounts[posting.GetDestination()] = struct{}{}
		}
		for key, value := range ls.metadata.All() {
			before, _ := beforeMetadata.Get(key)
			if !before.EqualVT(value) {
				accounts[key.Address] = struct{}{}
			}
		}
		for key := range beforeMetadata.All() {
			if !ls.metadata.Has(key) {
				accounts[key.Address] = struct{}{}
			}
		}
		if selected[name] == nil {
			selected[name] = map[string]bool{}
		}
		for address := range accounts {
			tracked, known := selected[name][address]
			if !known {
				tracked = ls.ephemeralCandidate(address, candidates[name])
				selected[name][address] = tracked
			}
			if !tracked {
				delete(accounts, address)
			}
		}
		ls.closeAdmissionMetadata(accounts, deltas[name])
		scratch.ledgers[name] = ls
	}

	return admission
}

// closeAdmissionMetadata independently predicts which preceding orders erase
// metadata. Unlike the FSM's bounded counters, the model can enumerate its
// immutable volume map and overlay balances to decide account liveness.
func (s *LedgerState) closeAdmissionMetadata(accounts map[string]struct{}, deltas admissionDeltas) {
	for address := range accounts {
		typ := s.match(address, s.compiled())
		if typ == nil || typ.Persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			continue
		}
		keys := map[VolumeKey]struct{}{}
		for key := range s.volumes.From(VolumeKey{Address: address}) {
			if key.Address != address {
				break
			}
			keys[key] = struct{}{}
		}
		for key := range deltas {
			if key.Address == address {
				keys[key] = struct{}{}
			}
		}
		live := false
		for key := range keys {
			pair := s.vol(key)
			balance := new(big.Int).Sub(pair.Input.ToBig(), pair.Output.ToBig())
			if delta := deltas[key]; delta != nil {
				balance.Add(balance, delta)
			}
			if balance.Sign() != 0 {
				live = true

				break
			}
		}
		if !live {
			for key := range s.metadata.From(MetaKey{Address: address}) {
				if key.Address != address {
					break
				}
				s.metadata = s.metadata.Delete(key)
			}
		}
	}
}

// foldScriptEffects folds what a script's admission-time run produces: its
// postings into deltas and the account metadata it sets into s. A run that
// fails folds nothing.
func (s *LedgerState) foldScriptEffects(ct *servicepb.CreateTransactionPayload, ov *saveOverlay, deltas admissionDeltas, inspect func(*scriptStore)) (map[string]struct{}, bool) {
	product, _, reason := s.produceScriptWith(ct, ov, deltas, map[VolumeKey]bool{}, inspect)
	if reason != "" {
		return nil, false
	}

	touched := map[string]struct{}{}
	for _, posting := range product.postings {
		touched[posting.GetSource()] = struct{}{}
		touched[posting.GetDestination()] = struct{}{}
	}
	deltas.fold(product.postings)
	for account, values := range product.accountMeta {
		if len(values) > 0 {
			touched[account] = struct{}{}
		}
		for key, val := range values {
			s.metadata = s.metadata.Set(MetaKey{Address: account, Key: key}, val)
		}
	}

	return touched, true
}

// isScriptError reports whether an interpreter error is a failure the script
// caused — its text, its vars, or the balances and metadata it read — which the
// server reports as NUMSCRIPT_EXECUTION_ERROR (convertNumscriptError,
// convertVMError). Library defects stay NUMSCRIPT_RUNTIME.
func isScriptError(err error) bool {
	return isErrorType[numscript.NegativeAmountErr](err) ||
		isErrorType[numscript.MissingVariableErr](err) ||
		isErrorType[numscript.InvalidAccountName](err) ||
		isErrorType[numscript.InvalidAsset](err) ||
		isErrorType[numscript.InvalidColor](err) ||
		isErrorType[numscript.InvalidScope](err) ||
		isErrorType[numscript.InvalidMonetaryLiteral](err) ||
		isErrorType[numscript.InvalidNumberLiteral](err) ||
		isErrorType[numscript.BadPortionParsingErr](err) ||
		isErrorType[numscript.MismatchedCurrencyError](err) ||
		isErrorType[numscript.DivideByZero](err) ||
		isErrorType[numscript.TypeError](err) ||
		isErrorType[numscript.MetadataNotFound](err) ||
		isErrorType[numscript.NegativeBalanceError](err) ||
		isErrorType[numscript.InvalidAllotmentSum](err) ||
		isErrorType[numscript.NegativePortion](err) ||
		isErrorType[numscript.InvalidRemainingAllotment](err) ||
		isErrorType[numscript.InvalidAllotmentInSendAll](err) ||
		isErrorType[numscript.InvalidUnboundedInSendAll](err) ||
		isErrorType[numscript.InvalidUnboundedAddressInScalingAddress](err) ||
		isErrorType[numscript.InvalidNestedMeta](err) ||
		isErrorType[numscript.CannotCastToString](err) ||
		isErrorType[numscript.CannotCastScopedAccountToString](err) ||
		isErrorType[numscript.CannotStoreScopedAccountInMeta](err) ||
		isErrorType[numscript.UnboundVariableErr](err) ||
		isErrorType[numscript.UnboundFunctionErr](err) ||
		isErrorType[numscript.BadArityErr](err) ||
		isErrorType[numscript.InvalidTypeErr](err) ||
		isErrorType[numscript.ExperimentalFeature](err) ||
		isErrorType[numscript.InvalidFeature](err)
}

func isErrorType[T error](err error) bool {
	var target T

	return errors.As(err, &target)
}

// NumscriptSelect resolves a read-side version selector per the documented
// resolution table: "" or "latest" is the greatest stored version, a full
// version is a lookup on that exact key, and a partial one ("1", "1.2") the
// greatest stored version in its range. Stored keys are canonical semver, so a
// range is the keys prefixed by the selector and a dot; a selector that is not
// canonical ("01.0.0", "1.02") or not a version ("x") matches no key.
func (s LedgerState) NumscriptSelect(name, selector string) (version, content string, ok bool) {
	if selector == "" || selector == "latest" {
		version = s.NumscriptLatest(name)
		content, ok = s.NumscriptContent(name, version)

		return version, content, ok
	}

	switch dots := strings.Count(selector, "."); {
	case dots == 2:
		content, ok = s.NumscriptContent(name, selector)

		return selector, content, ok
	case dots > 2:
		return "", "", false
	}

	var best semver.Version
	for k, c := range s.numscripts.From(NumscriptKey{Name: name}) {
		if k.Name != name {
			break
		}

		if !strings.HasPrefix(k.Version, selector+".") {
			continue
		}

		v, err := semver.Parse(k.Version)
		if err != nil {
			panic(fmt.Sprintf("oracle: stored numscript version %q is not canonical semver: %v", k.Version, err))
		}

		if !ok || v.Compare(best) > 0 {
			best, version, content, ok = v, k.Version, c, true
		}
	}

	return version, content, ok
}

// scriptRun is one committed script execution as template usage folds it: the
// library name it ran and its timestamp, nil while server-stamped and unlearned.
type scriptRun struct {
	template  string
	timestamp *commonpb.Timestamp
}

// scriptRuns lists, in log order, every committed execution of a library
// script: the transactions that ran one, and the metadata-only executions,
// whose timestamp falls back to their log's date.
func (s LedgerState) scriptRuns() []scriptRun {
	var out []scriptRun
	for i := range s.logs.Len() {
		rec := s.logs.Get(i)
		switch {
		case rec.kind == "account_metadata_updated":
			ts := rec.timestamp
			if ts == nil {
				ts = rec.date
			}
			out = append(out, scriptRun{template: rec.template, timestamp: ts})
		case rec.txID != 0:
			tx := s.txs.Get(int(rec.txID - 1))
			out = append(out, scriptRun{template: tx.template, timestamp: tx.timestamp})
		}
	}

	return out
}

// TemplateUsage counts the committed executions that ran a version of name.
func (s LedgerState) TemplateUsage(name string) uint64 {
	var n uint64
	for _, run := range s.scriptRuns() {
		if run.template == name {
			n++
		}
	}

	return n
}

// MetadataOnlyExecutions counts the committed executions that wrote account
// metadata alone.
func (s LedgerState) MetadataOnlyExecutions() uint64 {
	var n uint64
	for i := range s.logs.Len() {
		if s.logs.Get(i).kind == "account_metadata_updated" {
			n++
		}
	}

	return n
}

// TemplateLastUsed returns the greatest timestamp among the first count
// executions that ran name, in log order: the last_used of a usage counter that
// folded them. exact is false when one of them has a server-stamped timestamp
// the model has not learned yet; latest is then only a lower bound, nil when no
// timestamp is known.
func (s LedgerState) TemplateLastUsed(name string, count uint64) (latest *commonpb.Timestamp, exact bool) {
	exact = true
	for _, run := range s.scriptRuns() {
		if count == 0 {
			break
		}
		if run.template != name {
			continue
		}
		count--

		switch {
		case run.timestamp == nil:
			exact = false
		case latest == nil || run.timestamp.GetData() > latest.GetData():
			latest = run.timestamp
		}
	}

	return latest, exact
}
