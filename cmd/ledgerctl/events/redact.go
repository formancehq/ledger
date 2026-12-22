package events

import (
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl/redaction"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// Markers used when redacting secrets in structured (--json / --yaml /
// --result-file) and table output. Sentinels are intentionally distinguishable
// from any plausible secret value so downstream readers cannot confuse them
// with real data.
const (
	secretSet  = "(set)"
	secretNone = "(none)"
)

// redactSecret returns secretSet if s is non-empty, secretNone otherwise.
// Use for opaque secrets where preserving any byte of the original value would
// be a leak (PATs, OAuth client secrets, SASL passwords, HMAC keys).
func redactSecret(s string) string {
	if s == "" {
		return secretNone
	}

	return secretSet
}

// redactSinkConfigInPlace mutates cfg, replacing every secret-bearing field
// with a sentinel. HTTP endpoints use the shared sensitive-URL projection;
// other URL-shaped DSNs use the CLI obfuscation helpers. Non-secret connection
// details remain visible for operator troubleshooting.
//
// Call redactSinkConfig (which clones first) when handing the result to an
// encoder; this in-place variant is for callers that already own a deep copy.
func redactSinkConfigInPlace(cfg *ledgerpb.SinkConfig) {
	if cfg == nil {
		return
	}

	switch t := cfg.GetType().(type) {
	case *ledgerpb.SinkConfig_Kafka:
		if t.Kafka != nil {
			t.Kafka.SaslPassword = redactSecret(t.Kafka.GetSaslPassword())
		}
	case *ledgerpb.SinkConfig_Http:
		if t.Http != nil {
			if t.Http.GetEndpoint() != "" {
				if endpoint, ok := redaction.RedactHTTPURL(t.Http.GetEndpoint(), 0); ok {
					t.Http.Endpoint = endpoint
				} else {
					t.Http.Endpoint = sensitive.Marker
				}
			}
			t.Http.Secret = redactSecret(t.Http.GetSecret())
		}
	case *ledgerpb.SinkConfig_Clickhouse:
		if t.Clickhouse != nil {
			t.Clickhouse.Dsn = cmdutil.ObfuscateClickHouseDSN(t.Clickhouse.GetDsn())
		}
	case *ledgerpb.SinkConfig_Databricks:
		if t.Databricks != nil {
			redactDatabricksAuthInPlace(t.Databricks)
		}
	case *ledgerpb.SinkConfig_Nats:
		if t.Nats != nil {
			t.Nats.Url = obfuscateNATSURLs(t.Nats.GetUrl())
		}
	}
}

func obfuscateNATSURLs(value string) string {
	servers := strings.Split(value, ",")
	for index, server := range servers {
		trimmed := strings.TrimSpace(server)
		leading := server[:len(server)-len(strings.TrimLeft(server, " \t"))]
		trailing := server[len(strings.TrimRight(server, " \t")):]
		servers[index] = leading + cmdutil.ObfuscateURLUserinfo(trimmed) + trailing
	}

	return strings.Join(servers, ",")
}

// redactDatabricksAuthInPlace mutates d.Auth, masking the PAT or OAuth M2M
// client secret depending on which auth variant is set. Public fields
// (server hostname, HTTP path, catalog, schema, table, OAuth client_id) are
// left visible.
func redactDatabricksAuthInPlace(d *ledgerpb.DatabricksSinkConfig) {
	switch a := d.GetAuth().(type) {
	case *ledgerpb.DatabricksSinkConfig_Token:
		a.Token = redactSecret(a.Token)
	case *ledgerpb.DatabricksSinkConfig_OauthM2M:
		if a.OauthM2M != nil {
			a.OauthM2M.ClientSecret = redactSecret(a.OauthM2M.GetClientSecret())
		}
	}
}

// redactSinkConfig returns a deep clone of cfg with every secret-bearing
// field replaced by a sentinel. Safe to hand to EncodeStructured / printf
// without leaking PATs, OAuth client secrets, SASL passwords, HMAC keys, or
// URL credentials.
func redactSinkConfig(cfg *commonpb.SinkConfig) *commonpb.SinkConfig {
	if cfg == nil {
		return nil
	}

	cloned, _ := proto.Clone(cfg).(*ledgerpb.SinkConfig)
	redactSinkConfigInPlace(cloned)

	return cloned
}

// redactGetEventsSinksResponse returns a deep clone of resp with every sink
// config redacted. Sink statuses are cloned but otherwise untouched (they do
// not carry secrets).
func redactGetEventsSinksResponse(resp *servicepb.GetEventsSinksResponse) *servicepb.GetEventsSinksResponse {
	if resp == nil {
		return nil
	}

	cloned, _ := proto.Clone(resp).(*servicepb.GetEventsSinksResponse)
	for _, s := range cloned.GetSinks() {
		redactSinkConfigInPlace(s)
	}

	return cloned
}
