package otlplogs

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

// Logger changes the global provider, so this receiver test runs serially.
func TestLoggerExportsHTTP(t *testing.T) {
	previousProvider := otel.GetLoggerProvider()
	t.Cleanup(func() { otel.SetLoggerProvider(previousProvider) })
	received := make(chan *collector.ExportLogsServiceRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/logs" || r.Method != http.MethodPost {
			http.Error(w, "unexpected OTLP path", http.StatusNotFound)

			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}
		request := &collector.ExportLogsServiceRequest{}
		if err := proto.Unmarshal(body, request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}
		received <- request
		response, err := proto.Marshal(&collector.ExportLogsServiceResponse{})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		if _, err := w.Write(response); err != nil {
			t.Errorf("write OTLP response: %v", err)
		}
	}))
	defer server.Close()
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	logger, err := Logger(ModuleConfig{Exporter: OTLPExporter,
		OTLPConfig: &OTLPConfig{Mode: "http", Endpoint: endpoint.Host, Insecure: true},
		Output:     io.Discard, Level: logging.InfoLevel})
	require.NoError(t, err)
	provider := otel.GetLoggerProvider().(*sdklog.LoggerProvider)
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	logger.Info("http-export-regression")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, provider.ForceFlush(ctx))
	select {
	case request := <-received:
		records := request.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()
		require.Len(t, records, 1)
		require.Equal(t, "http-export-regression", records[0].GetBody().GetStringValue())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestLoggerRejectsUnsupportedMode(t *testing.T) {
	_, err := Logger(ModuleConfig{Exporter: OTLPExporter,
		OTLPConfig: &OTLPConfig{Mode: "unsupported"}, Output: io.Discard})
	require.ErrorContains(t, err, "unsupported OTLP log exporter mode")
}
