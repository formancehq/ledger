package events_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	json "encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	libtime "github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// webhookReceiver collects HTTP requests for test assertions.
type webhookReceiver struct {
	mu       sync.Mutex
	requests []receivedWebhook
}

type receivedWebhook struct {
	Body          []byte
	ContentType   string
	AuditSequence string
	Signature     string
}

func (r *webhookReceiver) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)

		r.mu.Lock()
		r.requests = append(r.requests, receivedWebhook{
			Body:          body,
			ContentType:   req.Header.Get("Content-Type"),
			AuditSequence: req.Header.Get("X-Audit-Sequence"),
			Signature:     req.Header.Get("X-Webhook-Signature"),
		})
		r.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}
}

func (r *webhookReceiver) getRequests() []receivedWebhook {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]receivedWebhook, len(r.requests))
	copy(out, r.requests)

	return out
}

func TestHTTPSinkIntegration_PublishAndReceive(t *testing.T) {
	t.Parallel()

	receiver := &webhookReceiver{}

	server := httptest.NewServer(receiver.handler())
	defer server.Close()

	store := newTestStore(t)
	proposer := &directProposer{store: store}
	logger := logging.Testing()

	registerLedger(t, store, "orders")

	now := libtime.Now()

	appendTestLogs(t, store,
		&commonpb.Log{
			Sequence: 1,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_CreateLedger{
					CreateLedger: &commonpb.CreatedLedgerLog{
						Name: "orders", CreatedAt: commonpb.NewTimestamp(now),
					},
				},
			},
		},
		&commonpb.Log{
			Sequence: 2,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						LedgerName: "orders",
						Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: commonpb.NewTransaction().
										WithPostings(commonpb.NewPosting("world", "bank", "USD", big.NewInt(1000))).
										WithID(1).WithTimestamp(now),
								},
							},
						}).WithID(1).WithDate(now),
					},
				},
			},
		},
	)

	sink, err := events.NewHTTPSink(events.HTTPSinkConfig{
		Endpoint: server.URL,
		Format:   events.FormatJSON,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	cfg := events.DefaultEmitterConfig()
	cfg.BatchSize = 10
	emitter := events.NewEmitter(store, sink, "http-sink", proposer, newPlanBuilder(t, store), logger, cfg, nil)
	emitter.Start()

	require.Eventually(t, func() bool {
		cursor, err := query.ReadSinkCursor(store, "http-sink")

		return err == nil && cursor >= 2
	}, 5*time.Second, 10*time.Millisecond, "emitter should process all logs")

	emitter.Stop()

	reqs := receiver.getRequests()
	require.Len(t, reqs, 2)

	for i, req := range reqs {
		var envelope struct {
			Version string `json:"version"`
			Audit   struct {
				Sequence uint64 `json:"sequence"`
			} `json:"audit"`
			Logs []json.RawMessage `json:"logs"`
		}
		require.NoError(t, json.Unmarshal(req.Body, &envelope))
		require.Equal(t, events.AuditEventVersion, envelope.Version)
		require.EqualValues(t, i+1, envelope.Audit.Sequence)
		require.Len(t, envelope.Logs, 1)
		require.Contains(t, string(envelope.Logs[0]), "orders")
		require.Equal(t, "application/json", req.ContentType)
		require.Equal(t, strconv.Itoa(i+1), req.AuditSequence)
	}
}

func TestHTTPSinkIntegration_HMACSignature(t *testing.T) {
	t.Parallel()

	const secret = "test-webhook-secret" // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.

	receiver := &webhookReceiver{}

	server := httptest.NewServer(receiver.handler())
	defer server.Close()

	store := newTestStore(t)
	proposer := &directProposer{store: store}
	logger := logging.Testing()

	registerLedger(t, store, "payments")

	now := libtime.Now()

	appendTestLogs(t, store,
		&commonpb.Log{
			Sequence: 1,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						LedgerName: "payments",
						Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: commonpb.NewTransaction().
										WithPostings(commonpb.NewPosting("world", "merchant", "EUR", big.NewInt(500))).
										WithID(1).WithTimestamp(now),
								},
							},
						}).WithID(1).WithDate(now),
					},
				},
			},
		},
	)

	sink, err := events.NewHTTPSink(events.HTTPSinkConfig{
		Endpoint: server.URL,
		Secret:   secret,
		Format:   events.FormatJSON,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	cfg := events.DefaultEmitterConfig()
	cfg.BatchSize = 10
	emitter := events.NewEmitter(store, sink, "http-hmac-sink", proposer, newPlanBuilder(t, store), logger, cfg, nil)
	emitter.Start()

	require.Eventually(t, func() bool {
		cursor, err := query.ReadSinkCursor(store, "http-hmac-sink")

		return err == nil && cursor >= 1
	}, 5*time.Second, 10*time.Millisecond, "emitter should process log")

	emitter.Stop()

	reqs := receiver.getRequests()
	require.Len(t, reqs, 1)

	// Verify HMAC signature
	require.NotEmpty(t, reqs[0].Signature)
	require.True(t, verifyHMAC(reqs[0].Body, secret, reqs[0].Signature),
		"HMAC signature should be valid")
}

func TestHTTPSinkIntegration_ProtobufFormat(t *testing.T) {
	t.Parallel()

	receiver := &webhookReceiver{}

	server := httptest.NewServer(receiver.handler())
	defer server.Close()

	store := newTestStore(t)
	proposer := &directProposer{store: store}
	logger := logging.Testing()

	registerLedger(t, store, "payments")

	now := libtime.Now()

	appendTestLogs(t, store,
		&commonpb.Log{
			Sequence: 1,
			Payload: &commonpb.LogPayload{
				Type: &commonpb.LogPayload_Apply{
					Apply: &commonpb.ApplyLedgerLog{
						LedgerName: "payments",
						Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
							Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
								CreatedTransaction: &commonpb.CreatedTransaction{
									Transaction: commonpb.NewTransaction().
										WithPostings(commonpb.NewPosting("world", "merchant", "EUR", big.NewInt(500))).
										WithID(1).WithTimestamp(now),
								},
							},
						}).WithID(1).WithDate(now),
					},
				},
			},
		},
	)

	sink, err := events.NewHTTPSink(events.HTTPSinkConfig{
		Endpoint: server.URL,
		Format:   events.FormatProto,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	cfg := events.DefaultEmitterConfig()
	cfg.BatchSize = 10
	emitter := events.NewEmitter(store, sink, "http-proto-sink", proposer, newPlanBuilder(t, store), logger, cfg, nil)
	emitter.Start()

	require.Eventually(t, func() bool {
		cursor, err := query.ReadSinkCursor(store, "http-proto-sink")

		return err == nil && cursor >= 1
	}, 5*time.Second, 10*time.Millisecond, "emitter should process log")

	emitter.Stop()

	reqs := receiver.getRequests()
	require.Len(t, reqs, 1)
	require.Equal(t, "application/protobuf", reqs[0].ContentType)

	// Deserialize protobuf
	var evt eventspb.AuditEvent
	require.NoError(t, evt.UnmarshalVT(reqs[0].Body))
	require.Equal(t, events.AuditEventVersion, evt.GetVersion())
	require.Equal(t, uint64(1), evt.GetAudit().GetSequence())
	require.Len(t, evt.GetLogs(), 1)
	require.Equal(t, "payments", evt.GetLogs()[0].GetPayload().GetApply().GetLedgerName())
}

func TestHTTPSinkIntegration_ServerError(t *testing.T) {
	t.Parallel()

	// Server returns 500 for all requests
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	sink, err := events.NewHTTPSink(events.HTTPSinkConfig{
		Endpoint: server.URL,
		Format:   events.FormatJSON,
	})
	require.NoError(t, err)

	defer func() { _ = sink.Close() }()

	// Publish directly (not through emitter) to verify error propagation
	evt := &eventspb.Event{
		Type:        commonpb.EventType_COMMITTED_TRANSACTION,
		Ledger:      "test",
		LogSequence: 1,
	}
	err = sink.Publish(t.Context(), testAuditEvents(evt))
	require.Error(t, err)
	require.Contains(t, err.Error(), "500")
}

// verifyHMAC verifies a "sha256=<hex>" signature against a body and secret.
func verifyHMAC(body []byte, secret, signature string) bool {
	if len(signature) < 8 || signature[:7] != "sha256=" {
		return false
	}

	expectedSig, err := hex.DecodeString(signature[7:])
	if err != nil {
		return false
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)

	return hmac.Equal(mac.Sum(nil), expectedSig)
}

func testAuditEvents(logEvents ...*eventspb.Event) []*eventspb.AuditEvent {
	entries := make([]*eventspb.AuditEvent, 0, len(logEvents))
	for _, event := range logEvents {
		entries = append(entries, &eventspb.AuditEvent{
			App:     events.EventApp,
			Version: events.AuditEventVersion,
			Audit:   &auditpb.AuditEntryView{Sequence: event.GetLogSequence(), Timestamp: event.GetDate()},
			Logs:    []*commonpb.Log{event.GetLog()},
		})
	}

	return entries
}

func requireAuditJSON(t *testing.T, data []byte, sequence uint64, ledger string) {
	t.Helper()
	var envelope struct {
		Version string `json:"version"`
		Audit   struct {
			Sequence uint64 `json:"sequence"`
		} `json:"audit"`
		Logs []json.RawMessage `json:"logs"`
	}
	require.NoError(t, json.Unmarshal(data, &envelope))
	require.Equal(t, events.AuditEventVersion, envelope.Version)
	require.Equal(t, sequence, envelope.Audit.Sequence)
	require.Len(t, envelope.Logs, 1)
	require.Contains(t, string(envelope.Logs[0]), ledger)
}
