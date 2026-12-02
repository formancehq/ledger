package clickhouse

import (
	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl/redaction"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

func Redact(raw string) string {
	// Parse comma-separated hosts as one authority. HTTP transport DSNs also
	// mask bare userinfo; native transport retains a non-secret username.
	if result, ok := redaction.RedactConnectionURL(raw, redaction.Policy{Schemes: []string{"clickhouse"}}, 0); ok {
		return result
	}
	if result, ok := redaction.RedactHTTPURL(raw, 0); ok {
		return result
	}

	return sensitive.Marker
}

// Registry declares the annotated fields owned by this configuration format.
func Registry() sensitive.Registry {
	return sensitive.Registry{
		"common.ClickHouseSinkConfig.dsn": Redact,
	}
}
