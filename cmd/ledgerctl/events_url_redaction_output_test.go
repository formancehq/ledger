package main

import (
	"context"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pterm/pterm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type eventsURLRedactionServer struct {
	servicepb.UnimplementedBucketServiceServer

	response      *servicepb.GetEventsSinksResponse
	applyRequests chan *servicepb.ApplyRequest
}

func (s *eventsURLRedactionServer) GetEventsSinks(context.Context, *servicepb.GetEventsSinksRequest) (*servicepb.GetEventsSinksResponse, error) {
	return s.response, nil
}

func (s *eventsURLRedactionServer) Apply(_ context.Context, request *servicepb.ApplyRequest) (*servicepb.ApplyResponse, error) {
	s.applyRequests <- request

	return &servicepb.ApplyResponse{}, nil
}

// Sequential because command execution redirects process-global stdout and
// pterm output while the local gRPC fixture serves multiple output modes.
func TestEventsCommandsRedactURLCredentialsInOutput(t *testing.T) {
	const (
		natsPassword       = "nats-output-password"
		natsToken          = "nats-output-token"        // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		natsNoSchemePass   = "nats-schemeless-password" // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		natsNoSchemeToken  = "nats-schemeless-token"    // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		httpPassword       = "http-output-password"
		httpQueryToken     = "http-query-token@private/value"    // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		httpUserinfoToken  = "http-userinfo-token@private/value" // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		httpHMACSecret     = "http-output-hmac-secret"           // #nosec G101 -- Synthetic fixture values used to test parsing or redaction.
		clickHousePassword = "clickhouse-output-prefix@clickhouse-output-secret"
	)

	fixture := &eventsURLRedactionServer{
		response: &servicepb.GetEventsSinksResponse{
			Sinks: []*commonpb.SinkConfig{
				{
					Name: "stream",
					Type: &commonpb.SinkConfig_Nats{Nats: &commonpb.NatsSinkConfig{
						Url: "nats://operator:" + natsPassword + "@one:4222,nats://" + natsToken + "@two:4222," +
							"operator:" + natsNoSchemePass + "@three:4222," + natsNoSchemeToken + "@four:4222",
						Topic: "events",
					}},
				},
				{
					Name: "webhook",
					Type: &commonpb.SinkConfig_Http{Http: &commonpb.HttpSinkConfig{
						Endpoint: "https://operator:" + httpPassword + "@hooks.example/events",
					}},
				},
				{
					Name: "analytics",
					Type: &commonpb.SinkConfig_Clickhouse{Clickhouse: &commonpb.ClickHouseSinkConfig{
						Dsn: "clickhouse://db.example:9000/ledger?password=" + clickHousePassword + "&secure=true",
					}},
				},
				{
					Name: "kafka-empty-secret",
					Type: &commonpb.SinkConfig_Kafka{Kafka: &commonpb.KafkaSinkConfig{
						Brokers:       []string{"kafka.example:9092"},
						Topic:         "events",
						SaslMechanism: "PLAIN",
					}},
				},
				{
					Name: "databricks-empty-token",
					Type: &commonpb.SinkConfig_Databricks{Databricks: &commonpb.DatabricksSinkConfig{
						ServerHostname: "databricks.example",
						Auth:           &commonpb.DatabricksSinkConfig_Token{},
					}},
				},
				{
					Name: "databricks-empty-client-secret",
					Type: &commonpb.SinkConfig_Databricks{Databricks: &commonpb.DatabricksSinkConfig{
						ServerHostname: "databricks.example",
						Auth: &commonpb.DatabricksSinkConfig_OauthM2M{OauthM2M: &commonpb.DatabricksOAuthM2M{
							ClientId: "client-id",
						}},
					}},
				},
			},
		},
		applyRequests: make(chan *servicepb.ApplyRequest, 16),
	}
	listControls := []string{
		"stream", "operator", "events", "one:4222", "two:4222", "three:4222", "four:4222",
		"hooks.example", "db.example", "secure=true",
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	servicepb.RegisterBucketServiceServer(server, fixture)
	serveResult := make(chan error, 1)
	go func() { serveResult <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-serveResult)
	})

	configDir := t.TempDir()
	t.Setenv("HOME", configDir)
	t.Setenv("XDG_CONFIG_HOME", configDir)
	t.Setenv("APPDATA", configDir)
	t.Setenv("LEDGERCTL_PROFILE", "")

	for _, format := range []string{"table", "json", "yaml"} {
		t.Run("list "+format, func(t *testing.T) {
			args := []string{
				"events", "list", "--server", listener.Addr().String(), "--insecure",
				"--tls-ca-cert=", "--tls-server-name=", "--result-file=",
				"--signing-key=", "--response-verify-key=", "--auth-token=test-token",
			}
			var resultPath string
			if format != "table" {
				args = append(args, "--"+format)
			}
			if format == "json" {
				resultPath = filepath.Join(t.TempDir(), "result.json")
				require.NoError(t, os.WriteFile(resultPath, nil, 0o600))
				args = append(args, "--result-file="+resultPath)
			}

			output := executeEventsCommand(t, args)
			for _, credential := range []string{natsPassword, natsToken, natsNoSchemePass, natsNoSchemeToken, httpPassword, "clickhouse-output-prefix", "clickhouse-output-secret"} {
				assert.NotContains(t, output, credential)
			}
			for _, control := range listControls {
				assert.Contains(t, output, control)
			}
			if format == "table" {
				assert.NotContains(t, output, "(set)")
				assert.Equal(t, 4, strings.Count(output, "(none)"))
			}

			if resultPath != "" {
				result, err := os.ReadFile(resultPath)
				require.NoError(t, err)
				for _, credential := range []string{natsPassword, natsToken, natsNoSchemePass, natsNoSchemeToken, httpPassword, "clickhouse-output-prefix", "clickhouse-output-secret"} {
					assert.NotContains(t, string(result), credential)
				}
				for _, control := range listControls {
					assert.Contains(t, string(result), control)
				}
			}
		})
	}

	type addSinkCase struct {
		stdin        string
		name         string
		flags        []string
		credentials  []string
		controls     []string
		httpEndpoint string
		httpSecret   string
	}
	addCases := []addSinkCase{
		{
			name: "Kafka SASL via stdin",
			flags: []string{
				"--kafka-brokers", "broker:9093", "--kafka-topic", "events", "--kafka-tls",
				"--kafka-sasl-mechanism", "SCRAM-SHA-256", "--kafka-sasl-credentials-stdin",
			},
			stdin:       `{"username":"producer","password":"kafka-output-canary\n "}`,
			credentials: []string{"kafka-output-canary"},
			controls:    []string{"stream", "broker:9093", "events"},
		},
		{
			name: "NATS password",
			flags: []string{
				"--nats-url", "nats://operator:" + natsPassword + "@one:4222",
				"--nats-topic", "events",
			},
			credentials: []string{natsPassword},
			controls:    []string{"stream", "operator", "one:4222", "events"},
		},
		{
			name: "NATS token",
			flags: []string{
				"--nats-url", "nats://" + natsToken + "@two:4222",
				"--nats-topic", "events",
			},
			credentials: []string{natsToken},
			controls:    []string{"stream", "two:4222", "events"},
		},
		{
			name: "scheme-less NATS password",
			flags: []string{
				"--nats-url", "operator:" + natsNoSchemePass + "@three:4222",
				"--nats-topic", "events",
			},
			credentials: []string{natsNoSchemePass},
			controls:    []string{"stream", "operator", "three:4222", "events"},
		},
		{
			name: "scheme-less NATS token",
			flags: []string{
				"--nats-url", natsNoSchemeToken + "@four:4222",
				"--nats-topic", "events",
			},
			credentials: []string{natsNoSchemeToken},
			controls:    []string{"stream", "four:4222", "events"},
		},
		{
			name: "HTTP password",
			flags: []string{
				"--http-endpoint", "https://operator:" + httpPassword + "@hooks.example/events",
				"--http-secret", httpHMACSecret,
			},
			credentials:  []string{httpPassword, httpHMACSecret},
			controls:     []string{"stream", "operator", "hooks.example"},
			httpEndpoint: "https://operator:" + httpPassword + "@hooks.example/events",
			httpSecret:   httpHMACSecret,
		},
		{
			name: "HTTP query token",
			flags: []string{
				"--http-endpoint", "https://hooks.example/events?access_token=" + url.QueryEscape(httpQueryToken) + "&mode=live",
			},
			credentials:  []string{httpQueryToken, url.QueryEscape(httpQueryToken)},
			controls:     []string{"stream", "hooks.example/events", "mode=live"},
			httpEndpoint: "https://hooks.example/events?access_token=" + url.QueryEscape(httpQueryToken) + "&mode=live",
		},
		{
			name: "HTTP passwordless userinfo",
			flags: []string{
				"--http-endpoint", "https://" + url.User(httpUserinfoToken).String() + "@hooks.example/events?mode=live",
			},
			credentials:  []string{httpUserinfoToken, url.User(httpUserinfoToken).String()},
			controls:     []string{"stream", "hooks.example/events", "mode=live"},
			httpEndpoint: "https://" + url.User(httpUserinfoToken).String() + "@hooks.example/events?mode=live",
		},
		{
			name: "ClickHouse query password",
			flags: []string{
				"--clickhouse-dsn", "clickhouse://db.example:9000/ledger?password=" + clickHousePassword + "&secure=true",
			},
			credentials: []string{"clickhouse-output-prefix", "clickhouse-output-secret"},
			controls:    []string{"stream", "db.example", "secure=true"},
		},
	}
	for _, scheme := range []string{"HTTP", "HTTPS", "hTtPs"} {
		endpoint := scheme + "://" + url.User(httpUserinfoToken).String() + "@hooks.example/events?mode=live"
		addCases = append(addCases, addSinkCase{
			name:         scheme + " passwordless userinfo",
			flags:        []string{"--http-endpoint", endpoint},
			credentials:  []string{httpUserinfoToken, url.User(httpUserinfoToken).String()},
			controls:     []string{"stream", "hooks.example/events", "mode=live"},
			httpEndpoint: endpoint,
		})
	}
	for _, format := range []string{"table", "json", "yaml"} {
		for _, addCase := range addCases {
			t.Run("add-sink "+format+" "+addCase.name, func(t *testing.T) {
				args := []string{
					"events", "add-sink", "--name", "stream",
					"--server", listener.Addr().String(), "--insecure",
					"--tls-ca-cert=", "--tls-server-name=", "--result-file=",
					"--signing-key=", "--response-verify-key=", "--auth-token=test-token",
				}
				args = append(args, addCase.flags...)
				var resultPath string
				if format != "table" {
					args = append(args, "--"+format)
				}
				if format == "json" {
					resultPath = filepath.Join(t.TempDir(), "result.json")
					require.NoError(t, os.WriteFile(resultPath, nil, 0o600))
					args = append(args, "--result-file="+resultPath)
				}

				output := executeEventsCommandWithInput(t, args, addCase.stdin)
				for _, credential := range addCase.credentials {
					assert.NotContains(t, output, credential)
				}
				for _, control := range addCase.controls {
					assert.Contains(t, output, control)
				}
				if addCase.httpEndpoint != "" {
					switch {
					case addCase.httpSecret != "":
						assert.Contains(t, output, "(set)")
					case format == "table":
						assert.NotContains(t, output, "Secret:")
					default:
						assert.Contains(t, output, "(none)")
					}
				}
				if resultPath != "" {
					result, err := os.ReadFile(resultPath)
					require.NoError(t, err)
					for _, credential := range addCase.credentials {
						assert.NotContains(t, string(result), credential)
					}
					for _, control := range addCase.controls {
						assert.Contains(t, string(result), control)
					}
				}

				select {
				case request := <-fixture.applyRequests:
					switch {
					case addCase.stdin != "":
						require.Len(t, request.GetUnsigned().GetRequests(), 1)
						kafka := request.GetUnsigned().GetRequests()[0].GetAddEventsSink().GetConfig().GetKafka()
						require.NotNil(t, kafka)
						assert.Equal(t, "producer", kafka.GetSaslUsername())
						assert.Equal(t, "kafka-output-canary\n ", kafka.GetSaslPassword())
					case addCase.httpEndpoint != "":
						require.Len(t, request.GetUnsigned().GetRequests(), 1)
						httpConfig := request.GetUnsigned().GetRequests()[0].GetAddEventsSink().GetConfig().GetHttp()
						require.NotNil(t, httpConfig)
						assert.Equal(t, addCase.httpEndpoint, httpConfig.GetEndpoint(), "Apply must receive the exact original endpoint")
						assert.Equal(t, addCase.httpSecret, httpConfig.GetSecret(), "Apply must receive the exact original HMAC secret")
					default:
						for _, credential := range addCase.credentials {
							assert.Contains(t, request.String(), credential, "Apply must receive the original credential")
						}
					}
				default:
					t.Fatal("events add-sink did not call Apply")
				}
			})
		}
	}
}

func executeEventsCommand(t *testing.T, args []string) string {
	t.Helper()

	return executeEventsCommandWithInput(t, args, "")
}

func executeEventsCommandWithInput(t *testing.T, args []string, input string) string {
	t.Helper()

	stdout, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
	require.NoError(t, err)
	originalStdout := os.Stdout
	os.Stdout = stdout
	pterm.SetDefaultOutput(stdout)
	defer func() {
		os.Stdout = originalStdout
		pterm.SetDefaultOutput(originalStdout)
	}()

	root := newRootCommand()
	root.SetIn(strings.NewReader(input))
	root.SetArgs(args)
	require.NoError(t, root.ExecuteContext(t.Context()))
	require.NoError(t, stdout.Close())

	output, err := os.ReadFile(stdout.Name())
	require.NoError(t, err)

	return string(output)
}
