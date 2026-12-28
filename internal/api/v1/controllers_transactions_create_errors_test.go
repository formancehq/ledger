package v1

import (
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/numscript"

	"github.com/formancehq/ledger/internal/api/common"
	ledgercontroller "github.com/formancehq/ledger/internal/controller/ledger"
	ledgerstore "github.com/formancehq/ledger/internal/storage/ledger"
)

func TestCreateTransactionErrorResponse(t *testing.T) {
	type testCase struct {
		name       string
		err        error
		scriptPath bool
		statusCode int
		code       string
		handled    bool
	}

	testCases := []testCase{
		{
			name:       "insufficient funds on the postings path",
			err:        &ledgercontroller.ErrInsufficientFunds{},
			statusCode: http.StatusBadRequest,
			code:       common.ErrInsufficientFund,
			handled:    true,
		},
		{
			name:       "insufficient funds on the script path",
			err:        &ledgercontroller.ErrInsufficientFunds{},
			scriptPath: true,
			statusCode: http.StatusBadRequest,
			code:       common.ErrInsufficientFund,
			handled:    true,
		},
		{
			name:       "numscript missing funds on the postings path",
			err:        numscript.MissingFundsErr{},
			statusCode: http.StatusBadRequest,
			code:       common.ErrInsufficientFund,
			handled:    true,
		},
		{
			name:       "numscript missing funds on the script path",
			err:        numscript.MissingFundsErr{},
			scriptPath: true,
			statusCode: http.StatusBadRequest,
			code:       common.ErrInsufficientFund,
			handled:    true,
		},
		{
			name:       "compilation failure on the postings path",
			err:        ledgercontroller.ErrCompilationFailed{},
			statusCode: http.StatusBadRequest,
			code:       common.ErrScriptCompilationFailed,
			handled:    true,
		},
		{
			name:       "compilation failure on the script path",
			err:        ledgercontroller.ErrCompilationFailed{},
			scriptPath: true,
			statusCode: http.StatusBadRequest,
			code:       common.ErrValidation,
			handled:    true,
		},
		{
			name:       "numscript parse error on the postings path",
			err:        ledgercontroller.ErrParsing{Source: "test"},
			statusCode: http.StatusBadRequest,
			code:       common.ErrScriptCompilationFailed,
			handled:    true,
		},
		{
			name:       "numscript parse error on the script path",
			err:        ledgercontroller.ErrParsing{Source: "test"},
			scriptPath: true,
			statusCode: http.StatusBadRequest,
			code:       common.ErrValidation,
			handled:    true,
		},
		{
			// Runtime errors stay with the common handler: the interpreter wraps
			// storage failures as runtime errors too, and those are server errors.
			name:       "numscript runtime error on the postings path",
			err:        ledgercontroller.ErrRuntime{Source: "test"},
			scriptPath: false,
			handled:    false,
		},
		{
			name:       "numscript runtime error on the script path",
			err:        ledgercontroller.ErrRuntime{Source: "test"},
			scriptPath: true,
			handled:    false,
		},
		{
			name:       "metadata override on the postings path",
			err:        &ledgercontroller.ErrMetadataOverride{},
			statusCode: http.StatusBadRequest,
			code:       common.ErrScriptMetadataOverride,
			handled:    true,
		},
		{
			name:       "metadata override on the script path",
			err:        &ledgercontroller.ErrMetadataOverride{},
			scriptPath: true,
			statusCode: http.StatusBadRequest,
			code:       common.ErrValidation,
			handled:    true,
		},
		{
			name:       "transaction reference conflict",
			err:        ledgerstore.ErrTransactionReferenceConflict{},
			statusCode: http.StatusConflict,
			code:       common.ErrConflict,
			handled:    true,
		},
		{
			name:    "unrelated error is left to the common handler",
			err:     errors.New("boom"),
			handled: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			statusCode, code, handled := createTransactionErrorResponse(tc.err, tc.scriptPath)
			require.Equal(t, tc.handled, handled)
			if !tc.handled {
				return
			}
			require.Equal(t, tc.statusCode, statusCode)
			require.Equal(t, tc.code, code)
		})
	}
}
