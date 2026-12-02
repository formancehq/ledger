package http

import (
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/require"
)

func TestOpenAPITypedMetadataResponses(t *testing.T) {
	t.Parallel()
	doc, err := openapi3.NewLoader().LoadFromFile("../../../openapi.yml")
	require.NoError(t, err)

	for path, item := range doc.Paths.Map() {
		if !strings.HasPrefix(path, "/v3") {
			continue
		}
		for _, operation := range item.Operations() {
			for status, response := range operation.Responses.Map() {
				if len(status) != 3 || status[0] != '2' || response.Value == nil {
					continue
				}
				if response.Value.Content.Get("application/json") == nil {
					continue
				}
				require.NotNil(t, response.Value.Content.Get(typedMetadataMediaType), "%s %s", operation.OperationID, status)
			}
		}
	}

	typed := doc.Components.Schemas["TypedMetadataValue"].Value
	for _, value := range []any{
		map[string]any{},
		map[string]any{"intValue": "9007199254740993"},
		map[string]any{"datetimeValue": "1577836800000000"},
		map[string]any{"nullValue": map[string]any{"original": "bad"}},
	} {
		require.NoError(t, typed.VisitJSON(value))
	}
	for _, value := range []any{
		map[string]any{"intValue": float64(9007199254740992)},
		map[string]any{"intValue": "1", "uintValue": "1"},
		map[string]any{"unknown": "1"},
	} {
		require.Error(t, typed.VisitJSON(value))
	}
}
