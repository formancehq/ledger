package http

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func newLedgerFilterHandler(t *testing.T) http.Handler {
	t.Helper()
	logger := logging.Testing()
	store, err := dal.NewStore(t.TempDir(), logger, noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	attrs := attributes.New()
	batch := store.OpenWriteSession()
	for i, name := range []string{"a", "b", "customer-c", "customer-d", "customer-e", "customer-f", "deleted"} {
		ledger := &commonpb.LedgerInfo{Name: name}
		if name == "deleted" {
			ledger.DeletedAt = &commonpb.Timestamp{}
		}
		require.NoError(t, state.SaveLedger(batch, name, ledger))
		if name == "customer-c" {
			for key, value := range map[string]*commonpb.MetadataValue{
				"unsigned": commonpb.NewUintValue(math.MaxUint64),
				"signed":   commonpb.NewIntValue(math.MaxInt64),
				"null":     {Type: &commonpb.MetadataValue_NullValue{NullValue: &commonpb.NullValue{}}},
				"empty":    {},
				"when":     {Type: &commonpb.MetadataValue_DatetimeValue{DatetimeValue: 123}},
			} {
				_, err := attrs.LedgerMetadata.Set(batch, domain.LedgerMetadataKey{LedgerName: name, Key: key}.Bytes(), value)
				require.NoError(t, err)
			}
		}
		if i >= 2 {
			for key, value := range map[string]*commonpb.MetadataValue{
				"environment": commonpb.NewStringValue("production"),
				"enabled":     commonpb.NewBoolValue(true),
				"count":       commonpb.NewIntValue(int64(i)),
				"code":        commonpb.NewStringValue("42"),
			} {
				_, err := attrs.LedgerMetadata.Set(batch, domain.LedgerMetadataKey{LedgerName: name, Key: key}.Bytes(), value)
				require.NoError(t, err)
			}
		}
	}
	require.NoError(t, batch.Commit())
	backend := ctrl.NewDefaultController(nil, store, logger, attrs, nil, nil, noop.NewMeterProvider().Meter("test"), nil)

	return NewHandler(logger, &DefaultBackend{Controller: backend}, internalauth.AuthConfig{}, version.Info{}, nil)
}

func TestListLedgerNameFilterHTTP(t *testing.T) {
	t.Parallel()
	handler := newLedgerFilterHandler(t)
	for _, filter := range []string{`name == "customer-e"`, `{"$match":{"name":"customer-e"}}`} {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v3/?filter="+url.QueryEscape(filter), nil))
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
		var body struct {
			Data []struct {
				Name string `json:"name"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
		require.Len(t, body.Data, 1)
		require.Equal(t, "customer-e", body.Data[0].Name)
	}
}

type ledgerFilterPage struct {
	Data []struct {
		Name string `json:"name"`
	} `json:"data"`
	Next     string `json:"next"`
	Previous string `json:"previous"`
	HasMore  bool   `json:"hasMore"`
}

func readLedgerFilterPage(t *testing.T, handler http.Handler, values url.Values) ledgerFilterPage {
	t.Helper()
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/v3/?"+values.Encode(), nil)
	request.Header.Set("X-Consistency", "stale")
	handler.ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var page ledgerFilterPage
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &page))
	require.Equal(t, page.Next != "", page.HasMore)

	return page
}

func ledgerFilterNames(page ledgerFilterPage) []string {
	names := make([]string, 0, len(page.Data))
	for _, ledger := range page.Data {
		names = append(names, ledger.Name)
	}

	return names
}

func TestListLedgerMetadataFiltersHTTP(t *testing.T) {
	t.Parallel()
	handler := newLedgerFilterHandler(t)
	for _, test := range []struct {
		text, structured string
		names            []string
	}{
		{`metadata[environment] == production`, `{"$match":{"metadata[environment]":"production"}}`, []string{"customer-c", "customer-d", "customer-e", "customer-f"}},
		{`metadata[enabled] == true`, `{"$match":{"metadata[enabled]":true}}`, []string{"customer-c", "customer-d", "customer-e", "customer-f"}},
		{`metadata[enabled] == "true"`, `{"$match":{"metadata[enabled]":"true"}}`, []string{}},
		{`metadata[count] == 3`, `{"$and":[{"$gte":{"metadata[count]":3}},{"$lte":{"metadata[count]":3}}]}`, []string{"customer-d"}},
		{`metadata[count] > 3`, `{"$gt":{"metadata[count]":3}}`, []string{"customer-e", "customer-f"}},
		{`metadata[code] == "42"`, `{"$match":{"metadata[code]":"42"}}`, []string{"customer-c", "customer-d", "customer-e", "customer-f"}},
		{`metadata[code] == 42`, `{"$and":[{"$gte":{"metadata[code]":42}},{"$lte":{"metadata[code]":42}}]}`, []string{}},
		{`metadata[missing] exists`, `{"$exists":{"metadata":"missing"}}`, []string{}},
		{`name contains "customer" and metadata[count] >= 4`, `{"$and":[{"$contains":{"name":"customer"}},{"$gte":{"metadata[count]":4}}]}`, []string{"customer-e", "customer-f"}},
		{`name == a or metadata[count] == 4`, `{"$or":[{"$match":{"name":"a"}},{"$and":[{"$gte":{"metadata[count]":4}},{"$lte":{"metadata[count]":4}}]}]}`, []string{"a", "customer-e"}},
		{`not (metadata[environment] exists)`, `{"$not":{"$exists":{"metadata":"environment"}}}`, []string{"a", "b"}},
		{`name contains "CUSTOMER"`, `{"$contains":{"name":"CUSTOMER"}}`, []string{}},
		{`name contains "%"`, `{"$contains":{"name":"%"}}`, []string{}},
		{`metadata[null] exists`, `{"$exists":{"metadata":"null"}}`, []string{}},
		{`metadata[empty] exists`, `{"$exists":{"metadata":"empty"}}`, []string{}},
		{`metadata[unsigned] == 9223372036854775807`, `{"$and":[{"$gte":{"metadata[unsigned]":9223372036854775807}},{"$lte":{"metadata[unsigned]":9223372036854775807}}]}`, []string{}},
		{`metadata[signed] == 9223372036854775807`, `{"$and":[{"$gte":{"metadata[signed]":9223372036854775807}},{"$lte":{"metadata[signed]":9223372036854775807}}]}`, []string{"customer-c"}},
		{`metadata[unsigned] > 9223372036854775807`, `{"$gt":{"metadata[unsigned]":9223372036854775807}}`, []string{"customer-c"}},
		{`metadata[when] == 123`, `{"$and":[{"$gte":{"metadata[when]":123}},{"$lte":{"metadata[when]":123}}]}`, []string{"customer-c"}},
		{`name == "absent"`, `{"$match":{"name":"absent"}}`, []string{}},
	} {
		t.Run(test.text, func(t *testing.T) {
			for _, filter := range []string{test.text, test.structured} {
				page := readLedgerFilterPage(t, handler, url.Values{"filter": {filter}})
				require.Equal(t, test.names, ledgerFilterNames(page), filter)
			}
		})
	}
	page := readLedgerFilterPage(t, handler, nil)
	require.Equal(t, []string{"a", "b", "customer-c", "customer-d", "customer-e", "customer-f"}, ledgerFilterNames(page))
}

func TestListLedgerFilteredPageWalksHTTP(t *testing.T) {
	t.Parallel()
	handler := newLedgerFilterHandler(t)
	for _, filter := range []string{`name contains "customer"`, `{"$contains":{"name":"customer"}}`} {
		for _, reverse := range []string{"false", "true"} {
			values := url.Values{"filter": {filter}, "pageSize": {"2"}, "reverse": {reverse}}
			first := readLedgerFilterPage(t, handler, values)
			require.NotEmpty(t, first.Next)
			require.Empty(t, first.Previous)
			values.Set("cursor", first.Next)
			second := readLedgerFilterPage(t, handler, values)
			require.Empty(t, second.Next)
			require.NotEmpty(t, second.Previous)
			expected := []string{"customer-c", "customer-d", "customer-e", "customer-f"}
			if reverse == "true" {
				expected = []string{"customer-f", "customer-e", "customer-d", "customer-c"}
			}
			require.Equal(t, expected, append(ledgerFilterNames(first), ledgerFilterNames(second)...))
			values.Set("cursor", second.Previous)
			previous := readLedgerFilterPage(t, handler, values)
			require.Equal(t, ledgerFilterNames(first), ledgerFilterNames(previous))
			require.Empty(t, previous.Previous)
		}
	}
}

func TestListLedgerInvalidFiltersHTTP(t *testing.T) {
	t.Parallel()
	handler := newLedgerFilterHandler(t)
	for _, filter := range []string{
		`name ==`, `name > "x"`, `name == true`, `name == 42`, `name == $name`, `name contains $name`,
		`mode == normal`, `address == "x"`, `metadata[x] contains "x"`, `metadata[x] == $value`,
		`{"$like":{"name":"%x%"}}`, `{"$contains":{"name":42}}`, `{"$match":{"name":false}}`,
		`{"$contains":{"metadata[x]":"x"}}`, `{"$exists":{"name":"x"}}`, `{"$match":{"name":null}}`,
		`{"$match":{"metadata[x]":[]}}`, `{"$and":[]}`, `{"$match":{"metadata[x]":{"$param":"x"}}}`,
	} {
		t.Run(filter, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v3/?filter="+url.QueryEscape(filter), nil))
			require.Equal(t, http.StatusBadRequest, response.Code, response.Body.String())
			require.Contains(t, response.Body.String(), `"errorCode":"INVALID_REQUEST"`)
			require.Contains(t, response.Body.String(), "filter")
		})
	}
}
