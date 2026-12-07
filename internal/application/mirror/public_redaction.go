package mirror

import (
	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl/redaction"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

// PublicRedactionStrategies declares the fields owned by mirror configs.
func PublicRedactionStrategies() sensitive.Registry {
	return sensitive.Registry{
		"common.PostgresMirrorSourceConfig.dsn":         redactPostgresDSN,
		"common.HttpMirrorSourceConfig.base_url":        redactMirrorHTTPURL,
		"common.OAuth2ClientCredentials.token_endpoint": redactMirrorHTTPURL,
	}
}

func redactPostgresDSN(raw string) string {
	if result, ok := redaction.RedactConnectionURL(raw, redaction.Policy{
		Schemes: []string{"postgres", "postgresql"}, AllowEmptyHost: true,
	}, 0); ok {
		return result
	}

	return sensitive.Marker
}

func redactMirrorHTTPURL(raw string) string {
	if result, ok := redaction.RedactHTTPURL(raw, 0); ok {
		return result
	}

	return sensitive.Marker
}
