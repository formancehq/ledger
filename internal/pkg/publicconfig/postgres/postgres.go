package postgres

import (
	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl/redaction"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

func Redact(raw string) string {
	if result, ok := redaction.RedactConnectionURL(raw, redaction.Policy{
		Schemes: []string{"postgres", "postgresql"}, AllowEmptyHost: true,
	}, 0); ok {
		return result
	}

	return sensitive.Marker
}

// Registry declares the annotated fields owned by this configuration format.
func Registry() sensitive.Registry {
	return sensitive.Registry{
		"common.PostgresMirrorSourceConfig.dsn": Redact,
	}
}
