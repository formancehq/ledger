package http

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	v2 "github.com/formancehq/ledger/v3/internal/adapter/v2"
	"github.com/formancehq/ledger/v3/internal/adapter/v2/celrewrite"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestLedgerInfoReadResponsesRedactCredentials(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../../openapi.yml")
	require.NoError(t, err)
	for index, source := range []*commonpb.MirrorSourceConfig{
		{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Http{Http: &commonpb.HttpMirrorSourceConfig{ // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
			BaseUrl: "https://reader:base-canary@source.example/prefix", Oauth2ClientCredentials: &commonpb.OAuth2ClientCredentials{ // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
				ClientId: "client", ClientSecret: "oauth-canary-2780", TokenEndpoint: "https://client:token-canary@auth.example/token", Scopes: []string{"ledger:read"},
			},
		}}},
		{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Http{Http: &commonpb.HttpMirrorSourceConfig{
			BaseUrl:                 "http://base-token-canary@source.example:8080/prefix?region=eu&access_token=query-canary",
			Oauth2ClientCredentials: &commonpb.OAuth2ClientCredentials{ClientId: "client", TokenEndpoint: "http://oauth-token-canary@auth.example/token"}, // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		}}},
		{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Http{Http: &commonpb.HttpMirrorSourceConfig{
			BaseUrl:                 "https://base-token-canary@source.example:8080/prefix?region=eu&access_token=query-canary",
			Oauth2ClientCredentials: &commonpb.OAuth2ClientCredentials{ClientId: "client", TokenEndpoint: "https://oauth-token-canary@auth.example/token"}, // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		}}},
		{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Postgres{Postgres: &commonpb.PostgresMirrorSourceConfig{ // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
			Dsn: "postgres://reader:pg-canary-2780@db.example/ledger?sslmode=require",
		}}},
	} {
		for _, path := range []string{"/v3/", "/v3/mirror"} {
			t.Run(fmt.Sprintf("source-%d%s", index, path), func(t *testing.T) {
				ledger := &commonpb.LedgerInfo{Name: "mirror", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR, MirrorSource: source}
				ledger.MirrorSyncProgress = &commonpb.MirrorSyncProgress{SourceLogCount: 9007199254740993}
				ledger.Metadata = map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("customer")}
				ledger.MetadataSchema = &commonpb.MetadataSchema{LedgerFields: map[string]*commonpb.MetadataFieldSchema{"owner": {}}}
				original := proto.Clone(ledger)
				backend := NewMockBackend(gomock.NewController(t))
				if path == "/v3/" {
					backend.EXPECT().ListLedgers(gomock.Any(), nil).Return(cursor.NewSliceCursor([]*commonpb.LedgerInfo{ledger}), nil)
				} else {
					backend.EXPECT().GetLedgerByName(gomock.Any(), "mirror").Return(ledger, nil)
				}
				handler := NewHandler(logging.Testing(), backend, internalauth.AuthConfig{}, version.Info{}, nil, WithRedactor(publicConfigTestRedactor))
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
				require.Equal(t, http.StatusOK, response.Code)
				require.Contains(t, response.Body.String(), `"name":"mirror"`)
				require.Contains(t, response.Body.String(), `"ledgerName":"source"`)
				require.NotContains(t, response.Body.String(), "canary")
				require.NotContains(t, response.Body.String(), "pg-canary-2780")
				require.True(t, proto.Equal(original, ledger), "controller-owned configuration was mutated")
				var body struct {
					Data any `json:"data"`
				}
				require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
				if list, ok := body.Data.([]any); ok {
					body.Data = list[0]
				}
				require.NoError(t, doc.Components.Schemas["LedgerInfo"].Value.VisitJSON(body.Data))
			})
		}
	}
}

func TestLedgerInfoReadWithoutRedactorLeavesResponseUntouched(t *testing.T) {
	t.Parallel()
	const endpoint = "https://reader:canary@source.example/ledger" // #nosec G101 -- Synthetic fixture value.
	for _, path := range []string{"/v3/", "/v3/mirror"} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			ledger := &commonpb.LedgerInfo{Name: "mirror", MirrorSource: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Http{Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: endpoint}}}}
			backend := NewMockBackend(gomock.NewController(t))
			if path == "/v3/" {
				backend.EXPECT().ListLedgers(gomock.Any(), nil).Return(cursor.NewSliceCursor([]*commonpb.LedgerInfo{ledger}), nil)
			} else {
				backend.EXPECT().GetLedgerByName(gomock.Any(), "mirror").Return(ledger, nil)
			}
			response := httptest.NewRecorder()
			NewHandler(logging.Testing(), backend, internalauth.AuthConfig{}, version.Info{}, nil).ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
			require.Equal(t, http.StatusOK, response.Code)
			require.Contains(t, response.Body.String(), endpoint)
		})
	}
}

func TestLedgerInfoReadMarshalFailureReturnsInternalError(t *testing.T) {
	for _, path := range []string{"/v3/", "/v3/mirror"} {
		t.Run(path, func(t *testing.T) {
			backend := NewMockBackend(gomock.NewController(t))
			ledger := &commonpb.LedgerInfo{Name: "mirror", Mode: commonpb.LedgerMode(999)}
			if path == "/v3/" {
				backend.EXPECT().ListLedgers(gomock.Any(), nil).Return(cursor.NewSliceCursor([]*commonpb.LedgerInfo{ledger}), nil)
			} else {
				backend.EXPECT().GetLedgerByName(gomock.Any(), "mirror").Return(ledger, nil)
			}
			response := httptest.NewRecorder()
			NewHandler(logging.Testing(), backend, internalauth.AuthConfig{}, version.Info{}, nil, WithRedactor(publicConfigTestRedactor)).ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
			require.Equal(t, http.StatusInternalServerError, response.Code)
			require.NotContains(t, response.Body.String(), "999")
			require.Contains(t, response.Body.String(), "INTERNAL_ERROR")
		})
	}
}

// These routed fixtures are also inputs to generated SDK get/list operations.
// Comparing the emitted rules prevents schema validation's permissive unknown
// properties from hiding a valueExpr property missing from generated models.
func TestLedgerInfoReadRewriteRules(t *testing.T) {
	t.Parallel()
	doc, err := openapi3.NewLoader().LoadFromFile("../../../openapi.yml")
	require.NoError(t, err)
	for _, tc := range []struct{ path, fixture string }{
		{"/v3/mirror", "testdata/ledger_info_rewrite_get.json"},
		{"/v3/", "testdata/ledger_info_rewrite_list.json"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			fixture, err := os.ReadFile(tc.fixture)
			require.NoError(t, err)
			var envelope struct {
				Data json.RawMessage `json:"data"`
			}
			require.NoError(t, json.Unmarshal(fixture, &envelope))
			if tc.path == "/v3/" {
				var rows []json.RawMessage
				require.NoError(t, json.Unmarshal(envelope.Data, &rows))
				envelope.Data = rows[0]
			}
			var input struct {
				MirrorSource json.RawMessage `json:"mirrorSource"`
			}
			require.NoError(t, json.Unmarshal(envelope.Data, &input))
			source := &commonpb.MirrorSourceConfig{}
			require.NoError(t, protojson.Unmarshal(input.MirrorSource, source))
			_, rewriteErr := celrewrite.NewRewriter(source.GetRewriteRules())
			require.NoError(t, rewriteErr, "read fixture must contain admission-valid rules")
			require.NotEmpty(t, source.GetAssetMappings(), "read fixture must cover assetMappings")
			_, mappingErr := v2.NewAssetMapper(source.GetAssetMappings())
			require.NoError(t, mappingErr, "read fixture must contain admission-valid asset mappings")
			ledger := &commonpb.LedgerInfo{Name: "mirror", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR, MirrorSource: source}
			backend := NewMockBackend(gomock.NewController(t))
			if tc.path == "/v3/" {
				backend.EXPECT().ListLedgers(gomock.Any(), nil).Return(cursor.NewSliceCursor([]*commonpb.LedgerInfo{ledger}), nil)
			} else {
				backend.EXPECT().GetLedgerByName(gomock.Any(), "mirror").Return(ledger, nil)
			}
			response := httptest.NewRecorder()
			NewHandler(logging.Testing(), backend, internalauth.AuthConfig{}, version.Info{}, nil, WithRedactor(publicConfigTestRedactor)).ServeHTTP(response, httptest.NewRequest(http.MethodGet, tc.path, nil))
			require.Equal(t, http.StatusOK, response.Code)
			// The generated protobuf projection follows EmitUnpopulated semantics:
			// scalar defaults and empty collection defaults are present in the
			// response even when the source fixture omits them.
			require.Contains(t, response.Body.String(), `"batchSize":0`)
			require.Contains(t, response.Body.String(), `"stop":false`)
			require.Contains(t, response.Body.String(), `"match":""`)
			var expected, actualEnvelope struct {
				Data json.RawMessage `json:"data"`
			}
			require.NoError(t, json.Unmarshal(fixture, &expected))
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &actualEnvelope))
			var expectedData, actualData any
			require.NoError(t, json.Unmarshal(expected.Data, &expectedData))
			require.NoError(t, json.Unmarshal(actualEnvelope.Data, &actualData))
			requireJSONSubset(t, expectedData, actualData)
			validationData := actualData
			if tc.path == "/v3/" {
				validationData = actualData.([]any)[0]
			}
			require.NoError(t, doc.Components.Schemas["LedgerInfo"].Value.VisitJSON(validationData))
		})
	}
	for _, scope := range []string{"createdTransaction", "revertedTransaction", "savedMetadata"} {
		rule := doc.Components.Schemas["MirrorSourceRead"].Value.Properties["rewriteRules"].Value.Items.Value.Properties[scope].Value
		actions := rule.Properties["actions"].Value.Items.Value
		metadata := actions.Properties["setMetadata"].Value
		require.Contains(t, metadata.Properties, "valueExpr")
		require.NotContains(t, metadata.Properties, "value_expr")
	}
	account := doc.Components.Schemas["MirrorSourceRead"].Value.Properties["rewriteRules"].Value.Items.Value.Properties["createdTransaction"].Value.Properties["actions"].Value.Items.Value.Properties["setAccountMetadata"].Value
	require.Contains(t, account.Properties, "valueExpr")
	require.NotContains(t, account.Properties, "value_expr")
	// Read fixes must preserve the separate creation contract.
	creation := doc.Components.Schemas["SetMetadataAction"].Value
	require.Contains(t, creation.Properties, "value_expr")
	require.NotContains(t, creation.Properties, "valueExpr")
	require.Contains(t, doc.Components.Schemas["SetAccountMetadataFromAddressReplacement"].Value.Required, "replacement")
}

func requireJSONSubset(t *testing.T, expected, actual any) {
	t.Helper()
	switch expected := expected.(type) {
	case map[string]any:
		actualMap, ok := actual.(map[string]any)
		require.True(t, ok, "expected object, got %T", actual)
		for key, value := range expected {
			actualValue, ok := actualMap[key]
			require.True(t, ok, "missing JSON property %q", key)
			requireJSONSubset(t, value, actualValue)
		}
	case []any:
		actualSlice, ok := actual.([]any)
		require.True(t, ok, "expected array, got %T", actual)
		require.GreaterOrEqual(t, len(actualSlice), len(expected))
		for i, value := range expected {
			requireJSONSubset(t, value, actualSlice[i])
		}
	default:
		require.Equal(t, expected, actual)
	}
}
