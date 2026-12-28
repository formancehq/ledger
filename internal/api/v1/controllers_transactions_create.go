package v1

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"

	"github.com/formancehq/go-libs/v5/pkg/transport/api"
	"github.com/formancehq/go-libs/v5/pkg/types/metadata"
	"github.com/formancehq/go-libs/v5/pkg/types/time"

	ledger "github.com/formancehq/ledger/internal"
	"github.com/formancehq/ledger/internal/api/common"
	ledgercontroller "github.com/formancehq/ledger/internal/controller/ledger"
	ledgerstore "github.com/formancehq/ledger/internal/storage/ledger"

	"github.com/formancehq/numscript"
)

type Script struct {
	ledgercontroller.Script
	Vars map[string]json.RawMessage `json:"vars"`
}

func (s Script) ToCore() (*ledgercontroller.Script, error) {
	s.Script.Vars = map[string]string{}
	for k, v := range s.Vars {

		m := make(map[string]json.RawMessage)
		if err := json.Unmarshal(v, &m); err != nil {
			var rawValue string
			if err := json.Unmarshal(v, &rawValue); err != nil {
				panic(err)
			}
			s.Script.Vars[k] = rawValue
			continue
		}

		// Is a monetary
		var asset string
		if err := json.Unmarshal(m["asset"], &asset); err != nil {
			return nil, fmt.Errorf("unmarshalling asset: %w", err)
		}
		amount := &big.Int{}
		if err := json.Unmarshal(m["amount"], amount); err != nil {
			return nil, fmt.Errorf("unmarshalling amount: %w", err)
		}

		s.Script.Vars[k] = fmt.Sprintf("%s %s", asset, amount)
	}
	return &s.Script, nil
}

type CreateTransactionRequest struct {
	Postings  ledger.Postings   `json:"postings"`
	Script    Script            `json:"script"`
	Timestamp time.Time         `json:"timestamp"`
	Reference string            `json:"reference"`
	Metadata  metadata.Metadata `json:"metadata" swaggertype:"object"`
}

func createTransaction(w http.ResponseWriter, r *http.Request) {
	l := common.LedgerFromContext(r.Context())

	payload := CreateTransactionRequest{}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		api.BadRequest(w, common.ErrValidation, errors.New("invalid transaction format"))
		return
	}

	if len(payload.Postings) > 0 && payload.Script.Plain != "" ||
		len(payload.Postings) == 0 && payload.Script.Plain == "" {
		api.BadRequest(w, common.ErrValidation, errors.New("invalid payload: should contain either postings or script"))
		return
	} else if len(payload.Postings) > 0 {
		if _, err := payload.Postings.Validate(); err != nil {
			api.BadRequest(w, common.ErrValidation, err)
			return
		}
		txData := ledger.TransactionData{
			Postings:  payload.Postings,
			Timestamp: payload.Timestamp,
			Reference: payload.Reference,
			Metadata:  payload.Metadata,
		}

		_, res, idempotencyHit, err := l.CreateTransaction(r.Context(), getCommandParameters(r, ledgercontroller.CreateTransaction{
			RunScript: ledgercontroller.TxToScriptData(txData, false),
		}))
		if err != nil {
			if statusCode, code, ok := createTransactionErrorResponse(err, false); ok {
				api.WriteErrorResponse(w, statusCode, code, err)
			} else {
				common.HandleCommonWriteErrors(w, r, err)
			}
			return
		}

		if idempotencyHit {
			w.Header().Set("Idempotency-Hit", "true")
		}

		api.Ok(w, []any{mapTransactionToV1(res.Transaction)})
		return
	}

	script, err := payload.Script.ToCore()
	if err != nil {
		api.BadRequest(w, common.ErrValidation, err)
		return
	}

	_, res, idempotencyHit, err := l.CreateTransaction(r.Context(), getCommandParameters(r, ledgercontroller.CreateTransaction{
		RunScript: ledgercontroller.RunScript{
			Script:    *script,
			Timestamp: payload.Timestamp,
			Reference: payload.Reference,
			Metadata:  payload.Metadata,
		},
	}))
	if err != nil {
		if statusCode, code, ok := createTransactionErrorResponse(err, true); ok {
			api.WriteErrorResponse(w, statusCode, code, err)
		} else {
			common.HandleCommonWriteErrors(w, r, err)
		}
		return
	}
	if idempotencyHit {
		w.Header().Set("Idempotency-Hit", "true")
	}

	api.Ok(w, []any{mapTransactionToV1(res.Transaction)})
}

// createTransactionErrorResponse maps the errors returned by the ledger controller to the
// v1 error codes. Interpreter errors are client errors: without these cases they fall
// through to common.HandleCommonWriteErrors, which reports them as 500 INTERNAL.
// The v1 contract has no INTERPRETER_* codes, so parse errors reuse the code each path
// already uses for compilation failures: COMPILATION_FAILED on the postings path,
// VALIDATION on the script path.
func createTransactionErrorResponse(err error, scriptPath bool) (int, string, bool) {
	switch {
	case errors.Is(err, &ledgercontroller.ErrInsufficientFunds{}), errors.Is(err, numscript.MissingFundsErr{}):
		return http.StatusBadRequest, common.ErrInsufficientFund, true
	case errors.Is(err, &ledgercontroller.ErrInvalidVars{}) || errors.Is(err, ledgercontroller.ErrCompilationFailed{}):
		if scriptPath {
			return http.StatusBadRequest, common.ErrValidation, true
		}
		return http.StatusBadRequest, common.ErrScriptCompilationFailed, true
	case errors.Is(err, ledgercontroller.ErrParsing{}):
		if scriptPath {
			return http.StatusBadRequest, common.ErrValidation, true
		}
		return http.StatusBadRequest, common.ErrScriptCompilationFailed, true
	case errors.Is(err, ledgercontroller.ErrRuntime{}):
		return http.StatusBadRequest, common.ErrValidation, true
	case errors.Is(err, &ledgercontroller.ErrMetadataOverride{}):
		if scriptPath {
			return http.StatusBadRequest, common.ErrValidation, true
		}
		return http.StatusBadRequest, common.ErrScriptMetadataOverride, true
	case errors.Is(err, ledgercontroller.ErrNoPostings) ||
		errors.Is(err, ledgercontroller.ErrInvalidIdempotencyInput{}):
		return http.StatusBadRequest, common.ErrValidation, true
	case errors.Is(err, ledgerstore.ErrTransactionReferenceConflict{}):
		return http.StatusConflict, common.ErrConflict, true
	}
	return 0, "", false
}
