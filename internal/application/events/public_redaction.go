package events

import (
	"strings"

	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl/redaction"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

// PublicRedactionStrategies declares the fields owned by event sink configs.
func PublicRedactionStrategies() sensitive.Registry {
	return sensitive.Registry{
		"common.NatsSinkConfig.url":       redactNATSURL,
		"common.ClickHouseSinkConfig.dsn": redactClickHouseDSN,
		"common.HttpSinkConfig.endpoint":  redactHTTPURL,
	}
}

func redactNATSURL(raw string) string {
	servers := strings.Split(raw, ",")
	for i, server := range servers {
		result, ok := redaction.RedactConnectionURL(server, redaction.Policy{
			Schemes: []string{"nats", "tls", "ws", "wss"}, MaskBareUserinfo: true, AllowEmptyHost: true,
		}, 0)
		if !ok {
			result = sensitive.Marker
		}
		servers[i] = result
	}

	return strings.Join(servers, ",")
}

func redactClickHouseDSN(raw string) string {
	if result, ok := redaction.RedactConnectionURL(raw, redaction.Policy{Schemes: []string{"clickhouse"}}, 0); ok {
		return result
	}
	if result, ok := redaction.RedactHTTPURL(raw, 0); ok {
		return result
	}

	return sensitive.Marker
}

func redactHTTPURL(raw string) string {
	if result, ok := redaction.RedactHTTPURL(raw, 0); ok {
		return result
	}

	return sensitive.Marker
}
