package admission

import (
	"maps"
	"net/url"
	"slices"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/reflect/protoreflect"

	v2 "github.com/formancehq/ledger/v3/internal/adapter/v2"
	"github.com/formancehq/ledger/v3/internal/adapter/v2/celrewrite"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl"
	"github.com/formancehq/ledger/v3/internal/pkg/semver"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// validateOrder validates request safety on a fully-constructed order before it
// enters the Raft pipeline, including clock-dependent cron viability that must
// not run during apply. This is the single validation gate for all write paths
// (gRPC, HTTP, bulk). Cron syntax failures remain audited FSM outcomes.
func validateOrder(order *raftcmdpb.Order) error {
	// VT unmarshalling does not guarantee valid UTF-8 for protobuf strings.
	// Reject malformed input before it can become an audited failure fact:
	// replay and the checker validate the persisted protobuf strings.
	if !validOrderUTF8(order.ProtoReflect()) {
		return &domain.BusinessError{Err: invalidUTF8Order{}}
	}

	if err := validateOrderLedgerName(order); err != nil {
		return &domain.BusinessError{Err: err}
	}
	if err := validateOrderKV(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderMetadata(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderAccountAddresses(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderContent(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderPreparedQuery(order); err != nil {
		return &domain.BusinessError{Err: err}
	}
	if err := validateOrderAccountType(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderCreateIndex(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderMirrorSource(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderSinkConfig(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderPostingColors(order); err != nil {
		return &domain.BusinessError{Err: err}
	}

	if err := validateOrderSigningKey(order); err != nil {
		return &domain.BusinessError{Err: err}
	}
	// Runs before the cron parser, which panics on a time zone prefix without a
	// following space.
	if err := validateOrderQueryCheckpointSchedule(order); err != nil {
		return &domain.BusinessError{Err: err}
	}
	if scheduleOrder := order.GetSystemScoped().GetSetQueryCheckpointSchedule(); scheduleOrder != nil {
		schedule, err := processing.CronParser.Parse(scheduleOrder.GetCron())
		if err == nil && processing.NonPositiveCronInterval(scheduleOrder.GetCron()) {
			return &domain.BusinessError{Err: &domain.ErrInvalidCronExpression{
				Expression: scheduleOrder.GetCron(),
				Details:    "schedule interval must be positive",
			}}
		}
		if err == nil && schedule.Next(time.Now()).IsZero() {
			return &domain.BusinessError{Err: &domain.ErrInvalidCronExpression{
				Expression: scheduleOrder.GetCron(),
				Details:    "schedule never fires",
			}}
		}
	}

	return nil
}

type invalidKVOrder struct{ message string }

func (e invalidKVOrder) Error() string        { return e.message }
func (invalidKVOrder) Kind() domain.ErrorKind { return domain.KindValidation }
func (invalidKVOrder) Reason() string         { return domain.ErrReasonValidation }
func (e invalidKVOrder) PublicDetails() (string, map[string]string, bool) {
	return e.message, nil, true
}

func validateOrderKV(order *raftcmdpb.Order) domain.Describable {
	ls := order.GetLedgerScoped()
	if ls == nil {
		return nil
	}
	var key string
	switch payload := ls.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_PutKv:
		key = payload.PutKv.GetKey()
		if len(payload.PutKv.GetValue()) > domain.MaxKVValueBytes {
			return invalidKVOrder{message: "KV value exceeds transport safety bound"}
		}
	case *raftcmdpb.LedgerScopedOrder_DeleteKv:
		key = payload.DeleteKv.GetKey()
	default:
		return nil
	}
	if key == "" || len(key) > domain.MaxKVKeyBytes {
		return invalidKVOrder{message: "KV key must contain 1 to 256 bytes"}
	}

	return nil
}

func validateOrderKVPolicy(order *raftcmdpb.Order, policy *commonpb.ClusterPolicy) domain.Describable {
	ls := order.GetLedgerScoped()
	if ls == nil {
		return nil
	}
	keyLimit, valueLimit := uint64(domain.DefaultKVKeyBytes), uint64(domain.DefaultKVValueBytes)
	if policy.GetKvMaxKeyBytes() != 0 {
		keyLimit = policy.GetKvMaxKeyBytes()
	}
	if policy.GetKvMaxValueBytes() != 0 {
		valueLimit = policy.GetKvMaxValueBytes()
	}
	switch payload := ls.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_PutKv:
		if uint64(len(payload.PutKv.GetKey())) > keyLimit || uint64(len(payload.PutKv.GetValue())) > valueLimit {
			return invalidKVOrder{message: "KV key or value exceeds the committed cluster policy limit"}
		}
	case *raftcmdpb.LedgerScopedOrder_DeleteKv:
		if uint64(len(payload.DeleteKv.GetKey())) > keyLimit {
			return invalidKVOrder{message: "KV key exceeds the committed cluster policy limit"}
		}
	}

	return nil
}

// invalidUTF8Order is an admission-only validation error. It never enters the
// FSM audit schema, and it does not echo malformed bytes to an API client.
type invalidUTF8Order struct{}

func (invalidUTF8Order) Error() string          { return "request contains invalid UTF-8" }
func (invalidUTF8Order) Kind() domain.ErrorKind { return domain.KindValidation }
func (invalidUTF8Order) Reason() string         { return domain.ErrReasonValidation }
func (invalidUTF8Order) PublicDetails() (string, map[string]string, bool) {
	return "request contains invalid UTF-8", nil, true
}

// Walk the protobuf graph iteratively. Some valid orders carry deeply nested
// values; a recursive string scan would impose an unrelated depth limit or
// exhaust the admission goroutine's stack before domain validation runs.
func validOrderUTF8(root protoreflect.Message) bool {
	stack := []protoreflect.Message{root}
	for len(stack) > 0 {
		message := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		valid := true
		message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
			check := func(value protoreflect.Value) bool {
				switch field.Kind() {
				case protoreflect.StringKind:
					return utf8.ValidString(value.String())
				case protoreflect.MessageKind:
					stack = append(stack, value.Message())
				}

				return true
			}
			switch {
			case field.IsMap():
				value.Map().Range(func(key protoreflect.MapKey, item protoreflect.Value) bool {
					if field.MapKey().Kind() == protoreflect.StringKind && !utf8.ValidString(key.String()) {
						valid = false

						return false
					}
					switch field.MapValue().Kind() {
					case protoreflect.StringKind:
						valid = utf8.ValidString(item.String())
					case protoreflect.MessageKind:
						stack = append(stack, item.Message())
					}

					return valid
				})
			case field.IsList():
				list := value.List()
				for i := 0; i < list.Len() && valid; i++ {
					valid = check(list.Get(i))
				}
			default:
				valid = check(value)
			}

			return valid
		})
		if !valid {
			return false
		}
	}

	return true
}

// validateOrderAccountType rejects identifiers that could later become
// oversized audited failure facts. The same bounds run in the FSM for orders
// received directly from Raft or replayed by the checker.
func validateOrderAccountType(order *raftcmdpb.Order) domain.Describable {
	ledgerScoped := order.GetLedgerScoped()
	if create, ok := ledgerScoped.GetPayload().(*raftcmdpb.LedgerScopedOrder_CreateLedger); ok {
		for _, name := range slices.Sorted(maps.Keys(create.CreateLedger.GetAccountTypes())) {
			if len(name) > domain.MaxAccountTypeNameLength {
				return domain.ErrAccountTypeNameTooLong
			}
			if name == "" {
				return &domain.ErrInvalidPattern{Pattern: "", Details: "account type name is required"}
			}
			if len(create.CreateLedger.GetAccountTypes()[name].GetPattern()) > domain.MaxAccountTypePatternLength {
				return domain.ErrAccountTypePatternTooLong
			}
		}

		return nil
	}

	apply, ok := ledgerScoped.GetPayload().(*raftcmdpb.LedgerScopedOrder_Apply)
	if !ok {
		return nil
	}
	switch d := apply.Apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_AddAccountType:
		at := d.AddAccountType.GetAccountType()
		if len(at.GetName()) > domain.MaxAccountTypeNameLength {
			return domain.ErrAccountTypeNameTooLong
		}
		if len(at.GetPattern()) > domain.MaxAccountTypePatternLength {
			return domain.ErrAccountTypePatternTooLong
		}
	case *raftcmdpb.LedgerApplyOrder_RemoveAccountType:
		if len(d.RemoveAccountType.GetName()) > domain.MaxAccountTypeNameLength {
			return domain.ErrAccountTypeNameTooLong
		}
	}

	return nil
}

// validateOrderPostingColors validates Color on every direct Posting attached
// to a CreateTransaction order, BEFORE admission extracts preload needs from
// those postings.
//
// Color flows directly from the request into the volume-key tuple admission
// uses for preload extraction, so a malformed value (e.g. `Color="A\x00B"`)
// would otherwise materialize a corrupted cache key before the FSM's own
// ValidateColor rejected the order. Validating here closes that window.
//
// Revert orders need no check here: their reversed postings inherit colors
// from the original transaction (via the coverage-gated TransactionState),
// already validated when that transaction was created.
//
// Postings produced by Numscript still get their second-pass validation in
// the FSM (`validatePostings` in processor_transaction.go); the FSM stays the
// audit-trail enforcement layer for script-resolved postings. This admission
// check only covers the direct-postings shape that bypasses the producer.
func validateOrderPostingColors(order *raftcmdpb.Order) domain.Describable {
	apply, ok := order.GetLedgerScoped().GetPayload().(*raftcmdpb.LedgerScopedOrder_Apply)
	if !ok {
		return nil
	}

	if d, ok := apply.Apply.GetData().(*raftcmdpb.LedgerApplyOrder_CreateTransaction); ok {
		for _, p := range d.CreateTransaction.GetPostings() {
			if err := domain.ValidateColor(p.GetColor()); err != nil {
				return err
			}
		}
	}

	return nil
}

// validateOrderLedgerName validates the ledger name carried by the LedgerScopedOrder
// wrapper. System-scoped orders have no ledger to validate.
func validateOrderLedgerName(order *raftcmdpb.Order) domain.Describable {
	ls := order.GetLedgerScoped()
	if ls == nil {
		return nil
	}

	if err := domain.ValidateLedgerName(ls.GetLedger()); err != nil {
		return err
	}

	// Reserve exact system names across all ledger-scoped orders.
	// "_" belongs to HTTP system routes; "_system" denotes system events.
	if ls.GetLedger() == "_" || ls.GetLedger() == "_system" {
		return ErrLedgerNameReservedPrefix
	}

	return nil
}

// validateOrderMetadata validates that all metadata keys and values in the order
// are safe for Pebble key encoding. Shape only — the size contract is enforced
// per command by validateCommandMetadata, which needs the replicated ceilings.
func validateOrderMetadata(order *raftcmdpb.Order) domain.Describable {
	return domain.ValidateOrderMetadataShape(order)
}

// validateOrderAccountAddresses validates metadata targets, including caller
// transaction account metadata. Resolved transaction postings and merged account
// metadata are also validated by the processor after Numscript resolution.
func validateOrderAccountAddresses(order *raftcmdpb.Order) domain.Describable {
	apply, ok := order.GetLedgerScoped().GetPayload().(*raftcmdpb.LedgerScopedOrder_Apply)
	if !ok {
		return nil
	}

	switch d := apply.Apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		return domain.ValidateAccountMetadataAddresses(d.ExecuteNumscript.GetAccountMetadata())
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		return domain.ValidateAccountMetadataAddresses(d.CreateTransaction.GetAccountMetadata())
	case *raftcmdpb.LedgerApplyOrder_AddMetadata:
		if t := d.AddMetadata.GetTarget().GetAccount(); t != nil {
			return domain.ValidateAccountAddress(t.GetAddr())
		}

		return nil
	case *raftcmdpb.LedgerApplyOrder_DeleteMetadata:
		if t := d.DeleteMetadata.GetTarget().GetAccount(); t != nil {
			return domain.ValidateAccountAddress(t.GetAddr())
		}

		return nil
	default:
		return nil
	}
}

// validateOrderContent enforces structural well-formedness on the order
// payload (currently CreateTransaction). It rejects orders that declare no
// content source (no postings, no inline script, no script reference) and
// orders that combine explicit postings with a script — both shapes silently
// produce an unintended transaction at the FSM (#452).
// Explicit postings must carry an amount; a present zero is valid.
//
// The "result must contain ≥1 posting" invariant — needed to catch numscripts
// that execute fine but emit no postings — lives on the FSM
// (processCreateTransaction) because only it sees the post-producer result.
func validateOrderContent(order *raftcmdpb.Order) domain.Describable {
	apply, ok := order.GetLedgerScoped().GetPayload().(*raftcmdpb.LedgerScopedOrder_Apply)
	if !ok {
		return nil
	}

	var o *raftcmdpb.CreateTransactionOrder
	var execute bool
	switch data := apply.Apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		o = data.CreateTransaction
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		execute = true
		o = &raftcmdpb.CreateTransactionOrder{Script: data.ExecuteNumscript.GetScript(), NumscriptReference: data.ExecuteNumscript.GetNumscriptReference(), Reference: data.ExecuteNumscript.GetReference()}
	default:
		return nil
	}
	if len(o.GetReference()) > domain.MaxTransactionReferenceLength {
		return domain.ErrTransactionReferenceTooLong
	}
	hasPostings := len(o.GetPostings()) > 0
	hasInlineScript := o.GetScript() != nil && o.GetScript().GetPlain() != ""
	// Two booleans on the reference because the two gates have different needs:
	//   - refPresent drives the conflict check: any reference (even nameless)
	//     signals the caller intended the script path, so postings alongside is
	//     ambiguous and must be rejected.
	//   - refValid drives the empty-payload check: a nameless reference is not
	//     real content (the FSM would surface ErrNumscriptNotFound{Name:""}),
	//     so an order with only `scriptReference: {}` is empty.
	refPresent := o.GetNumscriptReference() != nil
	refValid := refPresent && o.GetNumscriptReference().GetName() != ""
	if execute && !hasInlineScript && !refValid {
		return domain.ErrScriptRequired
	}

	switch {
	case hasPostings && (hasInlineScript || refPresent):
		return domain.ErrPostingsAndScriptConflict
	case !hasPostings && !hasInlineScript && !refValid:
		return domain.ErrEmptyTransaction
	}

	for _, posting := range o.GetPostings() {
		if posting.GetAmount() == nil {
			return ErrPostingAmountRequired
		}
	}

	// An executable reference's selector — the literal "latest" or a full semver
	// (omitted and partial selectors are read-only) — is state-independent, so it
	// is gated structurally for every accepted order. Script resolution runs far
	// later, and is short-circuited for an order the fold loop predicts the FSM
	// will skip, so a selector reaching the audit chain is decided here.
	if refValid {
		if v := o.GetNumscriptReference().GetVersion(); v != "latest" {
			if _, err := semver.Parse(v); err != nil {
				return &domain.ErrNumscriptInvalidVersion{Version: v}
			}
		}
	}

	return nil
}

// validateOrderCreateIndex rejects a CreateIndex order for an IndexID the
// builder has no backfill path for — which would otherwise be persisted as a
// registry entry whose backfill never runs or completes. ParseCanonical
// decodes any well-formed IndexID reachable from an HTTP/gRPC create body,
// including unsupported enum values (e.g. metadata:TARGET_TYPE_LEDGER:<key>,
// account_builtin:ACCT_BUILTIN_INDEX_UNSPECIFIED, log_builtin:...UNSPECIFIED),
// so this gate covers every index kind via indexes.Supported.
func validateOrderCreateIndex(order *raftcmdpb.Order) domain.Describable {
	switch op := order.GetSystemScoped().GetPayload().(type) {
	case *raftcmdpb.SystemScopedOrder_CreateBucketIndex:
		if !indexes.SupportsAuditField(op.CreateBucketIndex.GetId().GetAudit()) {
			return ErrIndexTargetUnsupported
		}
	case *raftcmdpb.SystemScopedOrder_DropBucketIndex:
		if !indexes.SupportsAuditField(op.DropBucketIndex.GetId().GetAudit()) {
			return ErrIndexTargetUnsupported
		}
	}

	apply, ok := order.GetLedgerScoped().GetPayload().(*raftcmdpb.LedgerScopedOrder_Apply)
	if !ok {
		return nil
	}

	ci, ok := apply.Apply.GetData().(*raftcmdpb.LedgerApplyOrder_CreateIndex)
	if ok && (!indexes.Supported(ci.CreateIndex.GetId()) ||
		indexes.SupportsAuditField(ci.CreateIndex.GetId().GetAudit())) {
		return ErrIndexTargetUnsupported
	}
	if _, audit := apply.Apply.GetDropIndex().GetId().GetKind().(*commonpb.IndexID_Audit); audit {
		return ErrIndexTargetUnsupported
	}

	return nil
}

// validateOrderPreparedQuery rejects prepared-query orders whose payload is
// malformed. After moving `ledger` off `common.PreparedQuery` onto the
// surrounding wrapper (PR #522), a request with a valid wrapper ledger but
// a nil/empty `query` (Create) or empty `name` (Update/Delete) no longer
// fails at `loadLedger("")`; it would silently reach the FSM and store /
// look up a nameless entry. This gate plus the matching FSM-side guard in
// processor_prepared_query.go closes the regression flagged on #522.
func validateOrderPreparedQuery(order *raftcmdpb.Order) domain.Describable {
	switch p := order.GetLedgerScoped().GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_CreatePreparedQuery:
		q := p.CreatePreparedQuery.GetQuery()
		if q == nil {
			return domain.ErrPreparedQueryRequired
		}

		if err := domain.ValidatePreparedQueryName(q.GetName()); err != nil {
			return err
		}

		// Reject a target the prepared-query executor cannot run (AUDIT, and any
		// non-executable value a gRPC caller could set directly) before it is
		// persisted, and validate each filter condition against that specific
		// target — not the union of REST targets — so an ACCOUNTS query cannot
		// store transaction-only conditions. Both gates share the commonpb
		// validity table with the compile layer (EN-1504).
		if !domain.IsPreparedQueryExecutableTarget(q.GetTarget()) {
			return domain.ErrPreparedQueryTargetUnsupported
		}

		if err := domain.ValidateFilterForTarget(q.GetFilter(), q.GetTarget()); err != nil {
			return err
		}

		return domain.ValidateFilterAdmissionShape(q.GetFilter())
	case *raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery:
		if err := domain.ValidatePreparedQueryName(p.UpdatePreparedQuery.GetName()); err != nil {
			return err
		}

		if !domain.IsPreparedQueryExecutableTarget(p.UpdatePreparedQuery.GetTarget()) {
			return domain.ErrPreparedQueryTargetUnsupported
		}
		if err := domain.ValidateFilterForTarget(p.UpdatePreparedQuery.GetFilter(), p.UpdatePreparedQuery.GetTarget()); err != nil {
			return err
		}

		return domain.ValidateFilterAdmissionShape(p.UpdatePreparedQuery.GetFilter())
	case *raftcmdpb.LedgerScopedOrder_DeletePreparedQuery:
		return domain.ValidatePreparedQueryName(p.DeletePreparedQuery.GetName())
	default:
		return nil
	}
}

// validateOrderMirrorSource requires a source for MIRROR creation and checks
// its configuration before the order is proposed. Otherwise an unusable
// source can reach the audit chain before the mirror worker sees it.
func validateOrderMirrorSource(order *raftcmdpb.Order) domain.Describable {
	// System-scoped orders carry no mirror source. The proto-generated
	// GetLedgerScoped/GetPayload getters are nil-safe by themselves, but
	// the explicit guard mirrors the rest of the validators in this file.
	ls := order.GetLedgerScoped()
	if ls == nil {
		return nil
	}

	create, ok := ls.GetPayload().(*raftcmdpb.LedgerScopedOrder_CreateLedger)
	if !ok {
		return nil
	}

	src := create.CreateLedger.GetMirrorSource()
	isMirror := create.CreateLedger.GetMode() == commonpb.LedgerMode_LEDGER_MODE_MIRROR
	if src == nil {
		if isMirror {
			return ErrMirrorModeRequiresSource
		}

		return nil
	}
	if !isMirror {
		return ErrMirrorSourceRequiresMirrorMode
	}

	// Compile the CEL rewrite rules before the order reaches the audit chain, so
	// a malformed rule (bad syntax, wrong output type, over the static caps)
	// fails fast instead of stalling the mirror worker on every batch. NewRewriter
	// performs exactly the same compilation the worker will, so a nil error here
	// guarantees the worker can build the rewriter.
	if _, err := celrewrite.NewRewriter(src.GetRewriteRules()); err != nil {
		return ErrMirrorRewriteRuleInvalid
	}

	// Same contract for asset mappings: NewAssetMapper is what the worker
	// builds, so a nil error here guarantees the mapper compiles there.
	if _, err := v2.NewAssetMapper(src.GetAssetMappings()); err != nil {
		return &mirrorAssetMappingError{cause: err}
	}

	if http := src.GetHttp(); http != nil {
		u, err := url.Parse(http.GetBaseUrl())
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return ErrMirrorHTTPURLInvalid
		}
	}

	pg := src.GetPostgres()
	if pg == nil {
		return nil
	}

	// Admission only: older committed configurations retain their runtime and
	// replay semantics during mixed-version upgrades.
	if _, ok := connectionurl.ParseShape(pg.GetDsn(), true); !ok {
		return ErrMirrorPostgresURLInvalid
	}

	iam := pg.GetAwsIamAuth()
	if iam == nil {
		return nil
	}

	if iam.GetRegion() == "" {
		return ErrMirrorIAMRegionRequired
	}

	// Driver option and IAM TLS validation belong to source construction. The
	// worker refuses unsafe TLS settings before installing IAM credentials.
	return nil
}

// validateOrderSigningKey rejects algorithms without a compiled verifier and
// keys whose encoding does not match that algorithm. Only Ed25519 is currently
// supported; its 32-byte key is stored in the versioned signing-key row.
func validateOrderSigningKey(order *raftcmdpb.Order) domain.Describable {
	reg, ok := order.GetSystemScoped().GetPayload().(*raftcmdpb.SystemScopedOrder_RegisterSigningKey)
	if !ok {
		return nil
	}
	if !signing.Supported(reg.RegisterSigningKey.GetAlgorithm()) {
		return ErrSigningAlgorithmUnsupported
	}

	if !signing.ValidPublicKey(reg.RegisterSigningKey.GetAlgorithm(), reg.RegisterSigningKey.GetPublicKey()) {
		return ErrSigningKeyInvalidLength
	}

	return nil
}
