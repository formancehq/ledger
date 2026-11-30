package http

import (
	"encoding/json"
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
			require.Equal(t, map[string]any{"type": "int64", "value": "42"}, body.Data.Metadata["signed"])
			require.Equal(t, map[string]any{"type": "datetime", "value": "1970-01-01T00:00:00Z"}, body.Data.Metadata["date"])
			require.Equal(t, map[string]any{"type": "null", "original": "bad"}, body.Data.Metadata["null"])
			require.Equal(t, typedMetadataMediaType, response.Header().Get("Content-Type"))
		} else {
			require.Equal(t, float64(42), body.Data.Metadata["signed"])
			require.True(t, strings.Contains(response.Body.String(), `"date":"1970-01-01T00:00:00Z"`))
		}
	}
}

func TestExplicitMetadataHTTPGRPCRoundTrip(t *testing.T) {
	t.Parallel()
	var action servicepb.BulkElement
	require.NoError(t, jsonPkg.Unmarshal([]byte(`{"action":"CREATE_TRANSACTION","data":{"metadata":{"date":{"type":"datetime","value":"2020-01-01T00:00:00Z"},"signed":{"type":"int64","value":"1"},"null":{"type":"null","original":"bad"},"omit":null}}}`), &action))
	values := action.Action.GetCreateTransaction().GetMetadata()
	require.IsType(t, &commonpb.MetadataValue_DatetimeValue{}, values["date"].GetType())
	require.IsType(t, &commonpb.MetadataValue_IntValue{}, values["signed"].GetType())
	require.NotContains(t, values, "omit")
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
	require.Equal(t, map[string]any{"type": "datetime", "value": "2020-01-01T00:00:00Z"}, body.Data.Metadata["date"])
	require.Equal(t, map[string]any{"type": "int64", "value": "1"}, body.Data.Metadata["signed"])
	require.Equal(t, map[string]any{"type": "null", "original": "bad"}, body.Data.Metadata["null"])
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
		{"bulk account metadata", commonpb.AccountMetadataToHTTPMap(map[string]*commonpb.MetadataMap{"users:a": {Values: values}})},
		{"saved metadata log", &commonpb.SavedMetadata{Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "users:a"}}}, Metadata: values}},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/v3/test", nil)
			request.Header.Set("Accept", typedMetadataMediaType)
			response := httptest.NewRecorder()
			writeOK(response, request, test.data)
			require.Equal(t, 200, response.Code)
			require.Contains(t, response.Body.String(), `"type":"int64"`)
			require.Contains(t, response.Body.String(), `"value":"42"`)
		})
	}
}

func TestExplicitMetadataPagedResponse(t *testing.T) {
	t.Parallel()
	request := httptest.NewRequest(http.MethodGet, "/v3/test/accounts", nil)
	request.Header.Set("Accept", typedMetadataMediaType)
	response := httptest.NewRecorder()
	writePageOK(response, request, []*commonpb.Account{{Metadata: map[string]*commonpb.MetadataValue{"signed": commonpb.NewIntValue(1)}}}, pageLinks{})
	require.Equal(t, 200, response.Code)
	require.Contains(t, response.Body.String(), `"type":"int64"`)
	require.Equal(t, typedMetadataMediaType, response.Header().Get("Content-Type"))
}
