package http

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	jsonPkg "github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestCreateLedgerBodyPreservesExplicitMetadata(t *testing.T) {
	t.Parallel()
	var body createLedgerBody
	require.NoError(t, jsonPkg.Unmarshal([]byte(`{"metadata":{"signed":{"intValue":"1"},"null":{"nullValue":{"original":"bad"}},"omit":null}}`), &body))
	require.IsType(t, &commonpb.MetadataValue_IntValue{}, body.Metadata.GetValues()["signed"].GetType())
	require.Equal(t, "bad", body.Metadata.GetValues()["null"].GetNullValue().GetOriginal())
	require.NotContains(t, body.Metadata.GetValues(), "omit")
}

func TestParseMetadataBodyPreservesExplicitGRPCVariants(t *testing.T) {
	t.Parallel()
	request := httptest.NewRequest(http.MethodPost, "/v3/test/metadata", strings.NewReader(`{"date":{"datetimeValue":"1577836800000000"},"signed":{"intValue":"1"},"unsigned":{"uintValue":"1"},"null":{"nullValue":{"original":"bad"}},"unset":{},"delete":null}`))
	response := httptest.NewRecorder()
	values, ok := parseMetadataBody(response, request)
	require.True(t, ok, response.Body.String())
	require.IsType(t, &commonpb.MetadataValue_DatetimeValue{}, values["date"].GetType())
	require.IsType(t, &commonpb.MetadataValue_IntValue{}, values["signed"].GetType())
	require.IsType(t, &commonpb.MetadataValue_UintValue{}, values["unsigned"].GetType())
	require.Equal(t, "bad", values["null"].GetNullValue().GetOriginal())
	require.Nil(t, values["unset"].GetType())
	require.NotContains(t, values, "delete")
}
