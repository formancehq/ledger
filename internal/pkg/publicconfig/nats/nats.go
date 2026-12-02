package nats

import (
	"strings"

	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl/redaction"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

func Redact(raw string) string {
	// NATS lists contain independent URLs, unlike ClickHouse multi-host DSNs.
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

// Registry declares the annotated fields owned by this configuration format.
func Registry() sensitive.Registry {
	return sensitive.Registry{
		"common.NatsSinkConfig.url": Redact,
	}
}
