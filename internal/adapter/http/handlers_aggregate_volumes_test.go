package http

import (
	"context"
	stdjson "encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// Decode the public wire values rather than reusing the server's typed DTO.
type aggregateVolumeWireJSON struct {
	Asset   string             `json:"asset"`
	Color   string             `json:"color"`
	Input   stdjson.RawMessage `json:"input"`
	Output  stdjson.RawMessage `json:"output"`
	Balance stdjson.RawMessage `json:"balance"`
}
type aggregateVolumesWireJSON struct {
	Volumes []aggregateVolumeWireJSON `json:"volumes"`
	Groups  []struct {
		Prefix  string                    `json:"prefix"`
		Volumes []aggregateVolumeWireJSON `json:"volumes"`
	} `json:"groups"`
}

func TestHandleAggregateVolumes_Success(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, ledgerName string, filter *commonpb.QueryFilter, opts query.AggregateOptions) (*commonpb.AggregateResult, error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.LessOrEqual(t, time.Until(deadline), ctrl.MaxAggregateVolumesDuration)
			require.NoError(t, ctx.Err())
			require.Equal(t, "my-ledger", ledgerName)
			require.Nil(t, filter)
			require.False(t, opts.UseMaxPrecision)
			require.Empty(t, opts.GroupByPrefixes)

			return &commonpb.AggregateResult{
				Volumes: []*commonpb.AggregatedVolume{
					{
						Asset:  "USD/2",
						Input:  commonpb.NewBigUintFromUint64(1000),
						Output: commonpb.NewBigUintFromUint64(400),
					},
				},
			}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/my-ledger/volumes", nil, map[string]string{
		"ledgerName": "my-ledger",
	})

	srv.handleAggregateVolumes(w, r)

	require.Equal(t, http.StatusOK, w.Code)

	wrapper := decodeResponse[BaseResponse[aggregateVolumesWireJSON]](t, w)
	resp := wrapper.Data
	require.Len(t, resp.Volumes, 1)
	require.Equal(t, "USD/2", resp.Volumes[0].Asset)
	require.Equal(t, "1000", string(resp.Volumes[0].Input))
	require.Equal(t, "400", string(resp.Volumes[0].Output))
	require.Equal(t, "600", string(resp.Volumes[0].Balance))
	require.Empty(t, resp.Groups)
}

func TestHandleAggregateVolumes_WithOptions(t *testing.T) {
	t.Parallel()

	var capturedOpts query.AggregateOptions
	var capturedFilter *commonpb.QueryFilter

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, filter *commonpb.QueryFilter, opts query.AggregateOptions) (*commonpb.AggregateResult, error) {
			capturedOpts = opts
			capturedFilter = filter

			return &commonpb.AggregateResult{}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet,
		"/my-ledger/volumes?useMaxPrecision=true&collapseColors=true&groupByPrefixes=users:,merchants:&filter="+
			url.QueryEscape(`address ^= "users:"`), nil, map[string]string{
			"ledgerName": "my-ledger",
		})

	srv.handleAggregateVolumes(w, r)

	require.Equal(t, http.StatusOK, w.Code)
	require.True(t, capturedOpts.UseMaxPrecision)
	require.True(t, capturedOpts.CollapseColors)
	require.Equal(t, []string{"users:", "merchants:"}, capturedOpts.GroupByPrefixes)
	require.NotNil(t, capturedFilter)
	require.Equal(t, "users:", capturedFilter.GetAddress().GetHardcodedPrefix())
}

func TestHandleAggregateVolumes_WithGroups(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _ *commonpb.QueryFilter, _ query.AggregateOptions) (*commonpb.AggregateResult, error) {
			return &commonpb.AggregateResult{
				Groups: []*commonpb.GroupedAggregateResult{
					{
						Prefix: "users:",
						Volumes: []*commonpb.AggregatedVolume{
							{
								Asset:  "EUR/2",
								Input:  commonpb.NewBigUintFromUint64(500),
								Output: commonpb.NewBigUintFromUint64(200),
							},
						},
					},
				},
			}, nil
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/my-ledger/volumes?groupByPrefixes=users:", nil, map[string]string{
		"ledgerName": "my-ledger",
	})

	srv.handleAggregateVolumes(w, r)

	require.Equal(t, http.StatusOK, w.Code)

	wrapper := decodeResponse[BaseResponse[aggregateVolumesWireJSON]](t, w)
	resp := wrapper.Data
	require.Len(t, resp.Groups, 1)
	require.Equal(t, "users:", resp.Groups[0].Prefix)
	require.Len(t, resp.Groups[0].Volumes, 1)
	require.Equal(t, "EUR/2", resp.Groups[0].Volumes[0].Asset)
	require.Equal(t, "500", string(resp.Groups[0].Volumes[0].Input))
	require.Equal(t, "200", string(resp.Groups[0].Volumes[0].Output))
	require.Equal(t, "300", string(resp.Groups[0].Volumes[0].Balance))
}

func TestHandleAggregateVolumes_MissingLedgerName(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/volumes", nil, map[string]string{
		"ledgerName": "",
	})

	srv.handleAggregateVolumes(w, r)

	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleAggregateVolumes_BackendError(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _ *commonpb.QueryFilter, _ query.AggregateOptions) (*commonpb.AggregateResult, error) {
			return nil, errors.New("internal error")
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/my-ledger/volumes", nil, map[string]string{
		"ledgerName": "my-ledger",
	})

	srv.handleAggregateVolumes(w, r)

	require.Equal(t, http.StatusInternalServerError, w.Code)
}

func TestHandleAggregateVolumes_LedgerNotFound(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _ *commonpb.QueryFilter, _ query.AggregateOptions) (*commonpb.AggregateResult, error) {
			return nil, &domain.ErrLedgerNotFound{Name: "missing"}
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/missing/volumes", nil, map[string]string{
		"ledgerName": "missing",
	})

	srv.handleAggregateVolumes(w, r)

	require.Equal(t, http.StatusNotFound, w.Code)
}

func TestHandleAggregateVolumes_NoLeaderError(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _ *commonpb.QueryFilter, _ query.AggregateOptions) (*commonpb.AggregateResult, error) {
			return nil, commonpb.ErrNoLeader
		}).AnyTimes()
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/my-ledger/volumes", nil, map[string]string{
		"ledgerName": "my-ledger",
	})

	srv.handleAggregateVolumes(w, r)

	require.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestHandleAggregateVolumes_FullRouteIntegration(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _ *commonpb.QueryFilter, _ query.AggregateOptions) (*commonpb.AggregateResult, error) {
			return &commonpb.AggregateResult{
				Volumes: []*commonpb.AggregatedVolume{
					{
						Asset:  "USD/2",
						Input:  commonpb.NewBigUintFromUint64(100),
						Output: commonpb.NewBigUintFromUint64(50),
					},
				},
			}, nil
		}).AnyTimes()

	handler := NewHandler(logging.Testing(), backend, internalauth.AuthConfig{}, version.Info{}, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/v3/my-ledger/volumes", nil)

	handler.ServeHTTP(w, r)

	require.Equal(t, http.StatusOK, w.Code)
}

// TestHandleAggregateVolumes_EmitsColorAlways pins the wire shape: the
// `color` field is present on every aggregate entry, including for the
// uncolored bucket (empty string). The OpenAPI contract documents
// color as first-class; an `omitempty` tag would drop the field exactly
// when color="" and break clients that expect it on every entry.
func TestHandleAggregateVolumes_EmitsColorAlways(t *testing.T) {
	t.Parallel()

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _ *commonpb.QueryFilter, opts query.AggregateOptions) (*commonpb.AggregateResult, error) {
			require.True(t, opts.CollapseColors, "?collapseColors=true must reach the backend")

			return &commonpb.AggregateResult{
				Volumes: []*commonpb.AggregatedVolume{
					{
						Asset:  "USD/2",
						Color:  "", // uncolored / collapsed bucket
						Input:  commonpb.NewBigUintFromUint64(100),
						Output: commonpb.NewBigUintFromUint64(30),
					},
				},
			}, nil
		})

	handler := NewHandler(logging.Testing(), backend, internalauth.AuthConfig{}, version.Info{}, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/v3/my-ledger/volumes?collapseColors=true", nil)

	handler.ServeHTTP(w, r)

	require.Equal(t, http.StatusOK, w.Code)
	require.Contains(t, w.Body.String(), `"color":""`,
		`empty color must surface as "color":"" not be omitted by omitempty`)
}

// TestHandleAggregateVolumes_DualFormatFilter is the endpoint-level EN-1511
// acceptance check for volumes: the same logical account selector passed via
// `?filter=` in the textual form and in the structured JSON form reaches the
// backend as the same QueryFilter.
func TestHandleAggregateVolumes_DualFormatFilter(t *testing.T) {
	t.Parallel()

	capture := func(t *testing.T, target string) *commonpb.QueryFilter {
		t.Helper()

		var captured *commonpb.QueryFilter

		backend := NewMockBackend(gomock.NewController(t))
		backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ string, filter *commonpb.QueryFilter, _ query.AggregateOptions) (*commonpb.AggregateResult, error) {
				captured = filter

				return &commonpb.AggregateResult{}, nil
			}).AnyTimes()
		srv := newTestServer(t, backend)

		w := httptest.NewRecorder()
		r := newRequest(t, http.MethodGet, target, nil, map[string]string{"ledgerName": "my-ledger"})
		srv.handleAggregateVolumes(w, r)

		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		require.NotNil(t, captured)

		return captured
	}

	fromText := capture(t, "/my-ledger/volumes?filter="+url.QueryEscape(`metadata[status] == "active"`))
	fromJSON := capture(t, "/my-ledger/volumes?filter="+url.QueryEscape(`{"$match":{"metadata[status]":"active"}}`))

	require.True(t, proto.Equal(fromText, fromJSON),
		"textual and JSON ?filter= forms must reach the backend as the same QueryFilter\n text: %v\n json: %v",
		fromText, fromJSON)
}

// TestHandleAggregateVolumes_FilterReachesBackend proves the canonical `filter`
// is the sole account selector: address and metadata conditions both reach the
// controller, and the removed `prefix=` parameter is no longer interpreted (its
// canonical replacement is the textual `address ^= "<prefix>"`).
func TestHandleAggregateVolumes_FilterReachesBackend(t *testing.T) {
	t.Parallel()

	capture := func(t *testing.T, target string) *commonpb.QueryFilter {
		t.Helper()

		var captured *commonpb.QueryFilter

		backend := NewMockBackend(gomock.NewController(t))
		backend.EXPECT().AggregateVolumes(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ string, filter *commonpb.QueryFilter, _ query.AggregateOptions) (*commonpb.AggregateResult, error) {
				captured = filter

				return &commonpb.AggregateResult{}, nil
			}).AnyTimes()
		srv := newTestServer(t, backend)

		w := httptest.NewRecorder()
		r := newRequest(t, http.MethodGet, target, nil, map[string]string{"ledgerName": "my-ledger"})
		srv.handleAggregateVolumes(w, r)

		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())

		return captured
	}

	// Address-prefix selection reaches the backend as a HardcodedPrefix (the sole
	// filter is not wrapped in a redundant 1-element $and).
	fromAddress := capture(t, "/my-ledger/volumes?filter="+url.QueryEscape(`address ^= "users:"`))
	require.NotNil(t, fromAddress)
	require.Equal(t, "users:", fromAddress.GetAddress().GetHardcodedPrefix())

	// Metadata selection reaches the backend as a field condition.
	fromMetadata := capture(t, "/my-ledger/volumes?filter="+url.QueryEscape(`metadata[status] == "active"`))
	require.NotNil(t, fromMetadata)
	require.NotNil(t, fromMetadata.GetField(), "metadata filter must reach the backend as a field condition")

	// The removed `prefix=` parameter must no longer be interpreted: passed alone
	// (no `filter=`), it yields an unfiltered read (nil filter).
	aliasOnly := capture(t, "/my-ledger/volumes?prefix=users:")
	require.Nil(t, aliasOnly, "the removed prefix= parameter must not build a filter")
}

// TestHandleAggregateVolumes_FilterInvalidForTarget checks that a malformed
// filter and a condition invalid on the Accounts target are both rejected with
// a 400 for both dual-format forms, without invoking the backend (the mock has
// no expectation, so any call fails the test).
func TestHandleAggregateVolumes_FilterInvalidForTarget(t *testing.T) {
	t.Parallel()

	// `ledger == ...` is a logs-only condition, invalid for the Accounts target;
	// `metadata[status ==` is syntactically malformed.
	for _, raw := range []string{
		`ledger == "main"`,
		`{"$match":{"ledger":"main"}}`,
		`metadata[status ==`,
	} {
		srv := newTestServer(t, NewMockBackend(gomock.NewController(t)))

		w := httptest.NewRecorder()
		r := newRequest(t, http.MethodGet, "/my-ledger/volumes?filter="+url.QueryEscape(raw), nil,
			map[string]string{"ledgerName": "my-ledger"})
		srv.handleAggregateVolumes(w, r)

		require.Equal(t, http.StatusBadRequest, w.Code, "raw: %s", raw)
	}
}

func TestAggregateVolumesMonetaryOptions(t *testing.T) {
	t.Parallel()
	value := &commonpb.AggregatedVolume{Asset: "USD", Color: "red", Input: commonpb.NewBigUintFromUint64(9007199254740993), Output: commonpb.NewBigUintFromUint64(9007199254740994)}
	result := &commonpb.AggregateResult{Volumes: []*commonpb.AggregatedVolume{value}, Groups: []*commonpb.GroupedAggregateResult{{Prefix: "users:", Volumes: []*commonpb.AggregatedVolume{value}}}}
	dto, err := toAggregateVolumesJSON(result)
	require.NoError(t, err)
	numeric, err := json.MarshalWithOptions(dto, commonpb.BigIntegersAsNumbers())
	require.NoError(t, err)
	require.Equal(t, `{"volumes":[{"asset":"USD","color":"red","input":9007199254740993,"output":9007199254740994,"balance":-1}],"groups":[{"prefix":"users:","volumes":[{"asset":"USD","color":"red","input":9007199254740993,"output":9007199254740994,"balance":-1}]}]}`, string(numeric))
	quoted, err := json.MarshalWithOptions(dto, commonpb.BigIntegersAsStrings())
	require.NoError(t, err)
	require.Equal(t, `{"volumes":[{"asset":"USD","color":"red","input":"9007199254740993","output":"9007199254740994","balance":"-1"}],"groups":[{"prefix":"users:","volumes":[{"asset":"USD","color":"red","input":"9007199254740993","output":"9007199254740994","balance":"-1"}]}]}`, string(quoted))
}

func TestHandleAggregateVolumesMonetaryHeader(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, header, amounts string }{
		{name: "default", amounts: `"input":9007199254740993,"output":9007199254740994,"balance":-1`},
		{name: "strings", header: "true", amounts: `"input":"9007199254740993","output":"9007199254740994","balance":"-1"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			backend := NewMockBackend(gomock.NewController(t))
			volume := &commonpb.AggregatedVolume{Asset: "USD", Input: commonpb.NewBigUintFromUint64(9007199254740993), Output: commonpb.NewBigUintFromUint64(9007199254740994)}
			backend.EXPECT().AggregateVolumes(gomock.Any(), "ledger", gomock.Any(), gomock.Any()).Return(&commonpb.AggregateResult{Groups: []*commonpb.GroupedAggregateResult{{Prefix: "world", Volumes: []*commonpb.AggregatedVolume{volume}}}}, nil)
			srv := newTestServer(t, backend)
			request := newRequest(t, http.MethodGet, "/ledger/volumes", nil, map[string]string{"ledgerName": "ledger"})
			if tc.header != "" {
				request.Header.Set("Formance-Bigint-As-String", tc.header)
			}
			response := httptest.NewRecorder()
			srv.handleAggregateVolumes(response, request)
			require.Equal(t, http.StatusOK, response.Code)
			require.Equal(t, `{"data":{"volumes":[],"groups":[{"prefix":"world","volumes":[{"asset":"USD","color":"",`+tc.amounts+`}]}]}}`+"\n", response.Body.String())
		})
	}
}

func TestHandleAggregateVolumes_TotalsAbove2Pow256(t *testing.T) {
	t.Parallel()

	above := new(big.Int).Lsh(big.NewInt(1), 257)
	input, err := commonpb.NewBigUint(above)
	require.NoError(t, err)

	backend := NewMockBackend(gomock.NewController(t))
	backend.EXPECT().AggregateVolumes(gomock.Any(), "my-ledger", gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _ *commonpb.QueryFilter, opts query.AggregateOptions) (*commonpb.AggregateResult, error) {
			return &commonpb.AggregateResult{Volumes: []*commonpb.AggregatedVolume{{
				Asset:  "USD/2",
				Input:  input,
				Output: commonpb.NewBigUintFromUint64(3),
			}}}, nil
		})
	srv := newTestServer(t, backend)

	w := httptest.NewRecorder()
	r := newRequest(t, http.MethodGet, "/my-ledger/volumes", nil, map[string]string{"ledgerName": "my-ledger"})
	srv.handleAggregateVolumes(w, r)

	require.Equal(t, http.StatusOK, w.Code)
	resp := decodeResponse[BaseResponse[aggregateVolumesWireJSON]](t, w).Data
	require.Len(t, resp.Volumes, 1)
	require.Equal(t, above.String(), string(resp.Volumes[0].Input))
	require.Equal(t, "3", string(resp.Volumes[0].Output))
	require.Equal(t, new(big.Int).Sub(above, big.NewInt(3)).String(), string(resp.Volumes[0].Balance))
}
