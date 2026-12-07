package http

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	jsonPkg "github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestAccountMetadataExplicitResponseOptIn(t *testing.T) {
	t.Parallel()
	account := &commonpb.Account{Metadata: map[string]*commonpb.MetadataValue{
		"signed": commonpb.NewIntValue(42),
		"date":   commonpb.NewDatetimeValue(0),
		"null":   commonpb.NewNullValue("bad"),
		"unset":  {},
	}}
	for _, test := range []struct{ accept string }{
		{""},
		{typedMetadataMediaType},
	} {
		request := httptest.NewRequest(http.MethodGet, "/v3/test/accounts/a", nil)
		if test.accept != "" {
			request.Header.Set("Accept", test.accept)
		}
		response := httptest.NewRecorder()
		writeOK(response, request, account)
		var body struct {
			Data struct {
				Metadata map[string]any `json:"metadata"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
		if test.accept != "" {
			require.Equal(t, map[string]any{"intValue": "42"}, body.Data.Metadata["signed"])
			require.Equal(t, map[string]any{"datetimeValue": "0"}, body.Data.Metadata["date"])
			require.Equal(t, map[string]any{"nullValue": map[string]any{"original": "bad"}}, body.Data.Metadata["null"])
			require.Equal(t, map[string]any{}, body.Data.Metadata["unset"])
			require.Equal(t, typedMetadataMediaType, response.Header().Get("Content-Type"))
		} else {
			require.Equal(t, float64(42), body.Data.Metadata["signed"])
			require.True(t, strings.Contains(response.Body.String(), `"date":"1970-01-01T00:00:00Z"`))
			require.Contains(t, body.Data.Metadata, "unset")
			require.Nil(t, body.Data.Metadata["unset"])
		}
	}
}

func TestTypedMetadataAcceptNegotiation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, accept string
		typed        bool
	}{
		{"exact", typedMetadataMediaType, true},
		{"list", typedMetadataMediaType + ", application/json", true},
		{"parameters", typedMetadataMediaType + "; charset=utf-8; q=0.8", true},
		{"case", "Application/Vnd.Formance.Typed-Metadata+Json", true},
		{"excluded", typedMetadataMediaType + "; q=0", false},
		{"json preferred", typedMetadataMediaType + ";q=0.5, application/json;q=1", false},
		{"wildcard prefers json", typedMetadataMediaType + ";q=0.1, */*;q=1", false},
		{"application wildcard prefers json", typedMetadataMediaType + ";q=0.1, application/*;q=0.8", false},
		{"application wildcard overrides global wildcard", typedMetadataMediaType + ";q=0.5, application/*;q=0.2, */*;q=1", true},
		{"exact json overrides wildcard", typedMetadataMediaType + ";q=0.5, application/json;q=0, */*;q=1", true},
		{"exact typed exclusion overrides wildcard", typedMetadataMediaType + ";q=0, */*;q=1", false},
		{"wildcard alone does not opt in", "*/*;q=1", false},
		{"ordinary", "application/json", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/", nil)
			r.Header.Set("Accept", tc.accept)
			w := httptest.NewRecorder()
			writeOK(w, r, &commonpb.Account{Metadata: map[string]*commonpb.MetadataValue{"signed": commonpb.NewIntValue(42)}})
			if tc.typed {
				require.Equal(t, typedMetadataMediaType, w.Header().Get("Content-Type"))
				require.Contains(t, w.Body.String(), `"intValue":"42"`)
			} else {
				require.Equal(t, "application/json", w.Header().Get("Content-Type"))
				require.NotContains(t, w.Body.String(), `"intValue"`)
			}
		})
	}
}

func TestExplicitMetadataHTTPGRPCRoundTrip(t *testing.T) {
	t.Parallel()
	var action servicepb.BulkElement
	require.NoError(t, jsonPkg.Unmarshal([]byte(`{"action":"CREATE_TRANSACTION","data":{"metadata":{"date":{"datetimeValue":"1577836800000000"},"signed":{"intValue":"1"},"null":{"nullValue":{"original":"bad"}},"unset":{},"omit":null}}}`), &action))
	values := action.Action.GetCreateTransaction().GetMetadata()
	require.IsType(t, &commonpb.MetadataValue_DatetimeValue{}, values["date"].GetType())
	require.IsType(t, &commonpb.MetadataValue_IntValue{}, values["signed"].GetType())
	require.NotContains(t, values, "omit")
	require.Nil(t, values["unset"].GetType())
	request := httptest.NewRequest(http.MethodGet, "/v3/test", nil)
	request.Header.Set("Accept", typedMetadataMediaType)
	response := httptest.NewRecorder()
	writeOK(response, request, &commonpb.Transaction{Metadata: values})
	var body struct {
		Data struct {
			Metadata map[string]any `json:"metadata"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Equal(t, map[string]any{"datetimeValue": "1577836800000000"}, body.Data.Metadata["date"])
	require.Equal(t, map[string]any{"intValue": "1"}, body.Data.Metadata["signed"])
	require.Equal(t, map[string]any{"nullValue": map[string]any{"original": "bad"}}, body.Data.Metadata["null"])
	require.Equal(t, map[string]any{}, body.Data.Metadata["unset"])
	require.NotContains(t, body.Data.Metadata, "omit")
}

func TestExplicitMetadataAcrossResponseProjections(t *testing.T) {
	t.Parallel()
	values := map[string]*commonpb.MetadataValue{"signed": commonpb.NewIntValue(42)}
	transaction := &commonpb.Transaction{Metadata: values}
	for _, test := range []struct {
		name string
		data any
	}{
		{"ledger", &commonpb.LedgerInfo{Metadata: values}},
		{"transaction", transaction},
		{"created transaction", &commonpb.CreatedTransaction{Transaction: transaction}},
		{"reverted transaction", &commonpb.RevertedTransaction{RevertTransaction: transaction}},
		{"saved metadata log", &commonpb.SavedMetadata{Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "users:a"}}}, Metadata: values}},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/v3/test", nil)
			request.Header.Set("Accept", typedMetadataMediaType)
			response := httptest.NewRecorder()
			writeOK(response, request, test.data)
			require.Equal(t, 200, response.Code)
			require.Contains(t, response.Body.String(), `"intValue":"42"`)
		})
	}
}

func TestTypedSavedLedgerMetadataLogFromAtomicApply(t *testing.T) {
	t.Parallel()
	values := map[string]*commonpb.MetadataValue{
		"large": commonpb.NewIntValue(9007199254740993),
		"date":  commonpb.NewDatetimeValue(1577836800000000),
	}
	apply := atomicApplyResponse(&servicepb.ApplyResponse{Logs: []*commonpb.Log{{
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_SavedLedgerMetadata{
			SavedLedgerMetadata: &commonpb.SavedLedgerMetadataLog{Ledger: "test", Metadata: values},
		}},
	}}}, nil)
	for _, tc := range []struct {
		name, accept, large, date string
	}{
		{"scalar", "", `"intValue":9007199254740993`, `"datetimeValue":1577836800000000`},
		{"typed", typedMetadataMediaType, `"intValue":"9007199254740993"`, `"datetimeValue":"1577836800000000"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/v3/_/apply", nil)
			r.Header.Set("Accept", tc.accept)
			w := httptest.NewRecorder()
			writeOKChecked(w, r, apply)
			require.Equal(t, http.StatusOK, w.Code)
			require.Contains(t, w.Body.String(), `"savedLedgerMetadata"`)
			require.Contains(t, w.Body.String(), tc.large)
			require.Contains(t, w.Body.String(), tc.date)
		})
	}
}

func TestTypedBulkAccountMetadataResponse(t *testing.T) {
	t.Parallel()
	values := map[string]*commonpb.MetadataValue{"signed": commonpb.NewIntValue(9007199254740993)}
	elements := []*servicepb.BulkElement{{Action: &servicepb.LedgerAction{
		Data: &servicepb.LedgerAction_AddMetadata{AddMetadata: &commonpb.SaveMetadataCommand{}},
	}}}
	results := []bulkResult{{log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{
			AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{AccountMetadata: map[string]*commonpb.MetadataMap{
				"users:a": {Values: values},
			}},
		},
	}}}}
	r := httptest.NewRequest(http.MethodPost, "/v3/test/bulk", nil)
	r.Header.Set("Accept", typedMetadataMediaType)
	w := httptest.NewRecorder()
	writeBulkResponse(w, r, elements, results, false)
	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"users:a":{"signed":{"intValue":"9007199254740993"}}`)
}

func TestExplicitMetadataPagedResponse(t *testing.T) {
	t.Parallel()
	request := httptest.NewRequest(http.MethodGet, "/v3/test/accounts", nil)
	request.Header.Set("Accept", typedMetadataMediaType)
	response := httptest.NewRecorder()
	writePageOK(response, request, []*commonpb.Account{{Metadata: map[string]*commonpb.MetadataValue{
		"signed": commonpb.NewIntValue(1), "unset": {}, "null": commonpb.NewNullValue(""),
	}}}, pageLinks{})
	require.Equal(t, 200, response.Code)
	require.Contains(t, response.Body.String(), `"intValue":"1"`)
	require.Contains(t, response.Body.String(), `"unset":{}`)
	require.Contains(t, response.Body.String(), `"null":{"nullValue":{"original":""}}`)
	require.Equal(t, typedMetadataMediaType, response.Header().Get("Content-Type"))
}

func TestExplicitMetadataCheckedResponsePreservesUnset(t *testing.T) {
	t.Parallel()
	request := httptest.NewRequest(http.MethodGet, "/v3/test/transactions/1", nil)
	request.Header.Set("Accept", typedMetadataMediaType)
	response := httptest.NewRecorder()
	writeOKChecked(response, request, &commonpb.Transaction{Metadata: map[string]*commonpb.MetadataValue{
		"unset": {}, "null": commonpb.NewNullValue(""),
	}})
	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, response.Body.String(), `"unset":{}`)
	require.Contains(t, response.Body.String(), `"null":{"nullValue":{"original":""}}`)
}

func TestExplicitMetadataResponseCanBeAppliedAtomically(t *testing.T) {
	t.Parallel()
	request := httptest.NewRequest(http.MethodGet, "/v3/test/accounts/a", nil)
	request.Header.Set("Accept", typedMetadataMediaType)
	response := httptest.NewRecorder()
	writeOK(response, request, &commonpb.Account{Metadata: map[string]*commonpb.MetadataValue{
		"signed": commonpb.NewIntValue(5), "unset": {}, "null": commonpb.NewNullValue("bad"),
	}})
	var body struct {
		Data struct {
			Metadata json.RawMessage `json:"metadata"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	batch, err := decodeAtomicApplyBatch([]byte(fmt.Sprintf(`{"requests":[{"apply":{"ledger":"test","action":{"addMetadata":{"metadata":%s}}}}]}`, body.Data.Metadata)))
	require.NoError(t, err)
	values := batch.GetRequests()[0].GetApply().GetAction().GetAddMetadata().GetMetadata()
	require.Equal(t, int64(5), values["signed"].GetIntValue())
	require.Nil(t, values["unset"].GetType())
	require.Equal(t, "bad", values["null"].GetNullValue().GetOriginal())
}
