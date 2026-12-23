package events_test

import (
	"encoding/json"
	"math/big"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	libtime "github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/filterexpr"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func TestHTTPSinkIntegration_PreparedQueryFiltersDoNotBlockDelivery(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		target     commonpb.QueryTarget
		expression string
	}{
		{"address prefix", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, `address ^= "users:"`},
		{"address exact parameter", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, `address == $address`},
		{"nested metadata", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, `metadata[tier] == "gold" and not address == "system"`},
		{"source prefix", commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, `source ^= "users:"`},
		{"destination exact", commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, `destination == "users:alice"`},
		{"target-aware log id", commonpb.QueryTarget_QUERY_TARGET_LOGS, `id between 3 and 9`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			filter, err := filterexpr.Parse(tc.expression, tc.target)
			require.NoError(t, err)
			require.NoError(t, domain.ValidateFilterAdmissionShape(filter, tc.target), "this definition must remain accepted")
			updated := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{Filter: filter}}}
			require.NoError(t, domain.ValidateFilterAdmissionShape(updated, tc.target), "updates must remain accepted too")

			receiver := &webhookReceiver{}
			server := httptest.NewServer(receiver.handler())
			defer server.Close()
			store := newTestStore(t)
			registerLedger(t, store, "orders")
			now := libtime.Now()
			appendTestLogs(t, store,
				&commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreatedPreparedQuery{
					CreatedPreparedQuery: &commonpb.CreatedPreparedQueryLog{
						Ledger: "orders", Query: &commonpb.PreparedQuery{Name: "customers", Target: tc.target, Filter: filter},
					},
				}}},
				&commonpb.Log{Sequence: 2, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_UpdatedPreparedQuery{
					UpdatedPreparedQuery: &commonpb.UpdatedPreparedQueryLog{
						Ledger: "orders", Name: "customers", PreviousFilter: filter, NewFilter: updated,
						PreviousTarget: &tc.target, NewTarget: &tc.target,
					},
				}}},
				&commonpb.Log{Sequence: 3, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{LedgerName: "orders", Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
						Payload: &commonpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransaction{
							Transaction: commonpb.NewTransaction().WithID(1).WithTimestamp(now).
								WithPostings(commonpb.NewPosting("world", "users:alice", "USD", big.NewInt(100))),
						}},
					}).WithID(1).WithDate(now)},
				}}},
			)

			sink, err := events.NewHTTPSink(events.HTTPSinkConfig{Endpoint: server.URL, Format: events.FormatJSON})
			require.NoError(t, err)
			defer func() { require.NoError(t, sink.Close()) }()
			emitter := events.NewEmitter(store, sink, "prepared-query-sink", &directProposer{store: store},
				newPlanBuilder(t, store), logging.Testing(), events.DefaultEmitterConfig(), nil)
			emitter.Start()
			defer emitter.Stop()
			require.Eventually(t, func() bool {
				cursor, err := query.ReadSinkCursor(store, "prepared-query-sink")

				return err == nil && cursor == 3
			}, 5*time.Second, 10*time.Millisecond, "create and update must not block the following transaction")
			emitter.Stop()

			requests := receiver.getRequests()
			require.Equal(t, 3, len(requests), "create, update and following transaction must all be delivered")
			for i, request := range requests {
				require.Equal(t, "application/json", request.ContentType)
				require.Equal(t, strconv.Itoa(i+1), request.AuditSequence)
				var envelope struct {
					Audit struct {
						Sequence uint64 `json:"sequence"`
					} `json:"audit"`
					Logs []json.RawMessage `json:"logs"`
				}
				require.NoError(t, json.Unmarshal(request.Body, &envelope))
				require.EqualValues(t, i+1, envelope.Audit.Sequence)
				require.Len(t, envelope.Logs, 1, "prepared-query logs must be delivered, not skipped")
			}

			var created struct {
				Logs []struct {
					Payload struct {
						CreatedPreparedQuery struct {
							Query struct {
								Filter json.RawMessage `json:"filter"`
							} `json:"query"`
						} `json:"createdPreparedQuery"`
					} `json:"payload"`
				} `json:"logs"`
			}
			require.NoError(t, json.Unmarshal(requests[0].Body, &created))
			decoded, err := commonpb.DecodeQueryFilterJSON(created.Logs[0].Payload.CreatedPreparedQuery.Query.Filter, tc.target)
			require.NoError(t, err)
			require.True(t, proto.Equal(filter, decoded), "delivered create must preserve the admitted filter")

			var changed struct {
				Logs []struct {
					Payload struct {
						UpdatedPreparedQuery struct {
							PreviousFilter json.RawMessage `json:"previousFilter"`
							NewFilter      json.RawMessage `json:"newFilter"`
						} `json:"updatedPreparedQuery"`
					} `json:"payload"`
				} `json:"logs"`
			}
			require.NoError(t, json.Unmarshal(requests[1].Body, &changed))
			decoded, err = commonpb.DecodeQueryFilterJSON(changed.Logs[0].Payload.UpdatedPreparedQuery.PreviousFilter, tc.target)
			require.NoError(t, err)
			require.True(t, proto.Equal(filter, decoded), "delivered update must preserve the previous definition")
			decoded, err = commonpb.DecodeQueryFilterJSON(changed.Logs[0].Payload.UpdatedPreparedQuery.NewFilter, tc.target)
			require.NoError(t, err)
			require.True(t, proto.Equal(updated, decoded), "delivered update must preserve the replacement definition")
			require.Contains(t, string(requests[2].Body), `"type":"NEW_TRANSACTION"`)
			require.Contains(t, string(requests[2].Body), `"users:alice"`)
		})
	}
}
