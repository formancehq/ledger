package http

import (
	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl/redaction"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

// Redact masks HTTP userinfo and credential options.
func Redact(raw string) string {
	if result, ok := redaction.RedactHTTPURL(raw, 0); ok {
		return result
	}

	return sensitive.Marker
}

// Registry declares the annotated fields owned by this configuration format.
func Registry() sensitive.Registry {
	return sensitive.Registry{
		"common.HttpSinkConfig.endpoint":                Redact,
		"common.HttpMirrorSourceConfig.base_url":        Redact,
		"common.OAuth2ClientCredentials.token_endpoint": Redact,
	}
}
