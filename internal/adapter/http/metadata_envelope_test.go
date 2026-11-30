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
	require.NoError(t, jsonPkg.Unmarshal([]byte(`{"metadata":{"signed":{"type":"int64","value":"1"},"null":{"type":"null","original":"bad"},"omit":null}}`), &body))
	require.IsType(t, &commonpb.MetadataValue_IntValue{}, body.Metadata.GetValues()["signed"].GetType())
	require.Equal(t, "bad", body.Metadata.GetValues()["null"].GetNullValue().GetOriginal())
	require.NotContains(t, body.Metadata.GetValues(), "omit")
}

func TestParseMetadataBodyPreservesExplicitGRPCVariants(t *testing.T) {
	t.Parallel()
	request := httptest.NewRequest(http.MethodPost, "/v3/test/metadata", strings.NewReader(`{"date":{"type":"datetime","value":"2020-01-01T00:00:00Z"},"signed":{"type":"int64","value":"1"},"unsigned":{"type":"uint64","value":"1"},"null":{"type":"null","original":"bad"},"delete":null}`))
	response := httptest.NewRecorder()
	values, ok := parseMetadataBody(response, request)
	require.True(t, ok, response.Body.String())
	require.IsType(t, &commonpb.MetadataValue_DatetimeValue{}, values["date"].GetType())
	require.IsType(t, &commonpb.MetadataValue_IntValue{}, values["signed"].GetType())
	require.IsType(t, &commonpb.MetadataValue_UintValue{}, values["unsigned"].GetType())
	require.Equal(t, "bad", values["null"].GetNullValue().GetOriginal())
	require.NotContains(t, values, "delete")
}
