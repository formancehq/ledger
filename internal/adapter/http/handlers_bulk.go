package http

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime/pprof"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"
	"github.com/formancehq/ledger/v3/internal/adapter/apierr"
	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/adapter/grpcerr"
	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// handleBulk handles POST /{ledgerName}/bulk to create multiple transactions/operations.
//
// The handler body runs under `pprof.Do` with the `component=admission.http`
// label so Pyroscope (CPU / block/delay / mutex profiles) can attribute its
// cost separately from the FSM pipeline (applier.main, applier.decoder,
// applier.committer). The label propagates to any child goroutines spawned
// inside the handler and — unlike a bare SetGoroutineLabels — is scoped to this
// call, so it does not leak onto subsequent requests served by the same
// goroutine on a reused (HTTP/1 keep-alive) connection.
//
// The labeled callback context is threaded into serveBulk via r.WithContext so
// downstream work reached through r.Context() (runBulk → applyRequests → the
// admission/apply path, and any goroutines it spawns) inherits the same pprof
// label rather than only the synchronous handler goroutine carrying it.
func (s *Server) handleBulk(w http.ResponseWriter, r *http.Request) {
	pprof.Do(r.Context(), pprof.Labels("component", "admission.http"), func(ctx context.Context) {
		s.serveBulk(w, r.WithContext(ctx))
	})
}

// serveBulk holds the actual bulk-handling logic, invoked under the
// admission.http pprof label by handleBulk.
func (s *Server) serveBulk(w http.ResponseWriter, r *http.Request) {
	ledgerName, ok := requireLedgerName(w, r)
	if !ok {
		return
	}

	// Parse JSON array of bulk elements directly into typed structs.
	var elements []*servicepb.BulkElement

	err := json.UnmarshalRead(r.Body, &elements)
	if err != nil {
		writeBulkErrorResponse(w, http.StatusBadRequest, "VALIDATION", err)

		return
	}

	if s.bulkMaxSize > 0 && len(elements) > s.bulkMaxSize {
		writeBulkErrorResponse(w, http.StatusRequestEntityTooLarge, "BULK_SIZE_EXCEEDED",
			fmt.Errorf("bulk size exceeded, max size is %d", s.bulkMaxSize))

		return
	}

	// A JSON null entry decodes to a nil element; everything downstream
	// relies on elements being non-nil.
	for i, elem := range elements {
		if elem == nil {
			writeBulkErrorResponse(w, http.StatusBadRequest, "VALIDATION",
				fmt.Errorf("element %d is null", i))

			return
		}
	}

	// Per-element scope check: each element may require a different granular
	// scope. Enforcement keys off auth being enabled — same as RequireScope and
	// the gRPC Apply handler — so an anonymous request with an empty or nil scope
	// set is denied by HasScope rather than skipped.
	if s.authCfg.Enabled {
		effective := internalauth.ExpandedScopesFromContext(r.Context())
		authPresented := internalauth.AuthPresentedFromContext(r.Context())

		for i, elem := range elements {
			req := convertBulkElementToRequest(ledgerName, elem)

			required := internalauth.RequiredScopeForRequest(req)
			if internalauth.HasScope(effective, required) {
				continue
			}

			// 401 when no credentials were presented (the anonymous fallback
			// covers reads only); 403 when a valid token was presented but
			// lacks the required scope.
			if !authPresented {
				writeBulkErrorResponse(w, http.StatusUnauthorized, "UNAUTHENTICATED",
					fmt.Errorf("element %d requires scope %s", i, required))

				return
			}

			writeBulkErrorResponse(w, http.StatusForbidden, "PERMISSION_DENIED",
				fmt.Errorf("element %d requires scope %s", i, required))

			return
		}
	}

	// Process bulk
	opts := bulkOptions{
		continueOnFailure: queryParamBool(r, "continueOnFailure"),
		atomic:            queryParamBool(r, "atomic"),
		idempotencyKey:    r.Header.Get("Idempotency-Key"),
	}
	if signedBatchFromContext(r.Context()) != nil && (!opts.atomic || len(elements) == 0) {
		writeBulkErrorResponse(w, http.StatusBadRequest, "VALIDATION", errors.New("signed bulk requires atomic=true and at least one element"))

		return
	}
	results := s.runBulk(r.Context(), ledgerName, elements, opts)

	// Write response
	writeBulkResponse(w, r, elements, results, opts.continueOnFailure)
}

// bulkOptions contains options for bulk processing.
type bulkOptions struct {
	continueOnFailure bool
	atomic            bool
	// idempotencyKey is the batch-level key (Idempotency-Key header) used when
	// atomic — the whole bulk is one proposal, so it has one identity. In
	// non-atomic mode each element keeps its own per-element key instead.
	idempotencyKey string
}

// bulkResult represents the result of a single bulk element.
type bulkResult struct {
	log *ledgerpb.LedgerLog
	err error
}

// convertBulkElementToRequest converts a servicepb.BulkElement to a servicepb.Request.
// The per-entry SkippableReasons list is hoisted onto the LedgerApplyRequest so
// admission validates it against the per-action whitelist and the FSM records
// an OrderSkippedLog when a matching business failure fires.
func convertBulkElementToRequest(ledgerName string, elem *servicepb.BulkElement) *servicepb.Request {
	applyRequest := &servicepb.LedgerApplyRequest{
		Ledger:           ledgerName,
		Action:           elem.Action,
		SkippableReasons: elem.SkippableReasons,
	}

	return &servicepb.Request{
		Type: &servicepb.Request_Apply{
			Apply: applyRequest,
		},
	}
}

// runBulk processes a list of bulk elements and returns the results.
func (s *Server) runBulk(ctx context.Context, ledgerName string, elements []*servicepb.BulkElement, opts bulkOptions) []bulkResult {
	if len(elements) == 0 {
		return nil
	}

	// Build requests slice + parallel per-element idempotency keys (used only in
	// non-atomic mode, where each element is its own proposal).
	requests := make([]*servicepb.Request, len(elements))
	keys := make([]string, len(elements))
	for i, elem := range elements {
		requests[i] = convertBulkElementToRequest(ledgerName, elem)
		keys[i] = elem.IdempotencyKey
	}

	if opts.atomic {
		return s.runBulkAtomic(ctx, opts.idempotencyKey, requests)
	}

	return s.runBulkSequential(ctx, requests, keys, opts.continueOnFailure)
}

// runBulkAtomic applies all requests as one atomic batch under a single
// idempotency key (the bulk-level Idempotency-Key header).
func (s *Server) runBulkAtomic(ctx context.Context, idempotencyKey string, requests []*servicepb.Request) []bulkResult {
	results := make([]bulkResult, len(requests))

	logs, err := s.applyRequests(ctx, idempotencyKey, requests...)
	if err != nil {
		// In atomic mode, if any action fails, all fail with the same error
		for i := range results {
			results[i] = bulkResult{err: err}
		}

		return results
	}

	for i, log := range logs {
		results[i] = bulkResult{log: log.GetPayload().GetApply().GetLog(), sequence: log.GetSequence()}
	}

	return results
}

// runBulkSequential applies requests one by one, each as its own proposal under
// its per-element idempotency key.
func (s *Server) runBulkSequential(ctx context.Context, requests []*servicepb.Request, keys []string, continueOnFailure bool) []bulkResult {
	results := make([]bulkResult, len(requests))
	hasError := false

	for i, request := range requests {
		if hasError && !continueOnFailure {
			results[i] = bulkResult{err: context.Canceled}

			continue
		}

		logs, err := s.applyRequests(ctx, keys[i], request)
		if err != nil {
			hasError = true
			results[i] = bulkResult{err: err}

			continue
		}

		if len(logs) == 0 {
			hasError = true
			results[i] = bulkResult{err: errors.New("no log returned from apply")}

			continue
		}

		results[i] = bulkResult{log: logs[0].GetPayload().GetApply().GetLog(), sequence: logs[0].GetSequence()}
	}

	return results
}

// writeBulkResponse writes the bulk response. Each per-element error is
// mapped to the HTTP status it would carry as a single request (via
// bulkElementError, which shares handleError's classifyError). The top-level status is
// then the "worst" of those statuses, with two rollup rules:
//
//   - **Aborted** (`context.Canceled` sentinel emitted by runBulkSequential
//     when `continueOnFailure=false` and a prior element failed): bulkElementError
//     returns 0 and the element contributes nothing to the rollup.
//   - **Authentication / authorization** (401/403): always surfaces.
//   - **Per-element business** (remaining 4xx): rolled up per
//     `continueOnFailure` — suppressed to 200 when opt-in, surfaced as its
//     own status (typically 400/404/409) otherwise.
//
// Any 5xx/429 status from infra/retryable/rate-limit errors always surfaces,
// with `Retry-After: 1` on 503 to match handleError.
func writeBulkResponse(w http.ResponseWriter, r *http.Request, elements []*servicepb.BulkElement, results []bulkResult, continueOnFailure bool) {
	worstBusiness := 0 // highest 4xx from a per-element business failure
	worstInfra := 0    // highest ≥429 from a retryable/infra/rate-limit error
	apiResults := make([]bulkAPIResult, len(results))
	skipResponse := queryParamBool(r, "skipResponse")

	for i, result := range results {
		responseType := servicepb.GetLedgerActionType(elements[i].Action)

		var data any

		if result.err != nil {
			st, code, description := bulkElementError(r, result.err)
			// Keep every result but never suppress authentication failures.
			if st == http.StatusUnauthorized || st == http.StatusForbidden {
				continueOnFailure = false
			}
			switch {
			case st == 0:
				// Aborted sentinel — no top-level status contribution.
			case st >= 500:
				if st > worstInfra {
					worstInfra = st
				}
			case st == http.StatusTooManyRequests:
				// KindResourceExhausted: retryable resource-limit, still
				// forced past the continueOnFailure rollup.
				if st > worstInfra {
					worstInfra = st
				}
			default:
				// 4xx per-element business error — subject to continueOnFailure.
				if st > worstBusiness {
					worstBusiness = st
				}
			}

			apiResults[i] = bulkAPIResult{
				ResponseType:     "ERROR",
				ErrorCode:        code,
				ErrorDescription: description,
			}

			continue
		}

		if result.log == nil || result.log.GetData() == nil || result.log.GetData().GetPayload() == nil {
			panic(emptyLogPayload("bulk", &commonpb.Log{Sequence: result.sequence}, nil))
		}
		if skipResponse {
			requireAcknowledgementSequence(result.sequence)
			apiResults[i].Sequence = result.sequence
		}

		// Extract data from log. Bulk entries that opted into
		// `skippableReasons` (per-entry, not on the payload) may surface as
		// an OrderSkipped payload here when the FSM matched a whitelisted
		// business failure; that case fills Data with an
		// OrderSkippedResponse — clients branch on `data.skipped` to
		// distinguish the skip path from the normal Transaction data
		// without an extra log fetch. The unitary POST endpoint does not
		// expose skippableReasons, so this branch is bulk-only.
		if log := result.log; log != nil {
			apiResults[i].LogID = log.GetId()
			if payload := log.GetData(); payload != nil {
				switch p := payload.GetPayload().(type) {
				case *commonpb.LedgerLogPayload_CreatedTransaction:
					if !skipResponse {
						data = p.CreatedTransaction.GetTransaction()
					}
				case *commonpb.LedgerLogPayload_AccountMetadataUpdated:
					if !skipResponse {
						data = commonpb.AccountMetadataToHTTPMap(p.AccountMetadataUpdated.GetAccountMetadata())
					}
				case *commonpb.LedgerLogPayload_OrderSkipped:
					data = OrderSkippedResponse{
						Skipped: true,
						Reason:  domain.ReasonString(p.OrderSkipped.GetReason()),
						Code:    p.OrderSkipped.GetCode(),
						Facts:   p.OrderSkipped.GetFacts(),
					}
				}
			}
		}

		apiResults[i] = bulkAPIResult{
			ResponseType: responseType,
			Data:         data,
			LogID:        apiResults[i].LogID,
			Sequence:     apiResults[i].Sequence,
		}
	}

	statusCode := http.StatusOK
	switch {
	case worstInfra > 0:
		statusCode = worstInfra
		if worstInfra == http.StatusServiceUnavailable {
			// Match handleError's leader-loss / cache-horizon branch: give
			// callers the same backoff hint on single requests.
			w.Header().Set("Retry-After", "1")
		}
	case worstBusiness > 0 && !continueOnFailure:
		statusCode = worstBusiness
	}

	response := bulkResponse{Data: apiResults}
	writeJSONResponse(w, r, statusCode, response)
}

// bulkElementError renders a per-element failure with the status and
// description handleError answers for it on a single request. The code is the
// apierr or signing reason, CAPABILITY_UNAVAILABLE for a local capability
// rejection, INTERNAL_ERROR for a contradicting reason/code pair, and the
// generic "ERROR" for other failures without a reason. The runBulkSequential
// context.Canceled sentinel marking skipped elements has no single-request
// counterpart: it carries status 0 and contributes nothing to the rollup — the
// originating error drives it.
func bulkElementError(r *http.Request, err error) (status int, code, description string) {
	if errors.Is(err, context.Canceled) {
		return 0, "ERROR", err.Error()
	}

	// Retryable infra sentinels handled before Describable dispatch,
	// mirroring handleError.
	if errors.Is(err, ledgerpb.ErrNoLeader) || errors.Is(err, plan.ErrCacheHorizonExceeded) {
		return http.StatusServiceUnavailable, "UNAVAILABLE", err.Error()
	}

	c := classifyError(err)
	code = "ERROR"
	if reason, ok := grpcerr.SigningReason(err); ok {
		code = reason
	} else if d, ok := apierr.Describe(err); ok {
		code = d.Reason
	} else if _, ok := apierr.InvalidWire(err); ok {
		code = c.code
	} else if c.code == "CAPABILITY_UNAVAILABLE" {
		code = c.code
	}

	return c.status, code, c.publicMessage(r, err)
}

// writeBulkErrorResponse writes a bulk error response.
func writeBulkErrorResponse(w http.ResponseWriter, statusCode int, errorCode string, err error) {
	errorMsg := ""
	if err != nil {
		errorMsg = err.Error()
	}

	writeJSONResponse(w, nil, statusCode, bulkResponse{
		ErrorCode:    errorCode,
		ErrorMessage: errorMsg,
	})
}

// bulkAPIResult represents a single result in the API response.
type bulkAPIResult struct {
	ErrorCode        string `json:"errorCode,omitempty"`
	ErrorDescription string `json:"errorDescription,omitempty"`
	Data             any    `json:"data,omitempty"`
	ResponseType     string `json:"responseType"`
	LogID            uint64 `json:"logID"`
	Sequence         uint64 `json:"sequence,omitempty"`
}

// OrderSkippedResponse is the bulk-entry response body returned when an entry
// opted into `skippableReasons` (per-entry field, not on the CreateTransaction
// payload) and the FSM matched one of the listed reasons. Clients branch on
// `data.skipped` to distinguish the skip path from a normal CreatedTransaction
// data payload without an extra log fetch.
type OrderSkippedResponse struct {
	Skipped bool              `json:"skipped"`
	Reason  string            `json:"reason"`
	Code    string            `json:"code"`
	Facts   map[string]string `json:"facts,omitempty"`
}

// bulkResponse is the response structure for bulk operations.
type bulkResponse struct {
	Data         []bulkAPIResult `json:"data,omitempty"`
	ErrorCode    string          `json:"errorCode,omitempty"`
	ErrorMessage string          `json:"errorMessage,omitempty"`
}
