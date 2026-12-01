// Package publicconfig projects connector configuration into detached public views.
package publicconfig

import (
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

// Registry binds each annotated configuration field to its owning URL policy.
var registry = sensitive.Registry{
	"common.PostgresMirrorSourceConfig.dsn":         redactPostgres,
	"common.NatsSinkConfig.url":                     redactNATS,
	"common.ClickHouseSinkConfig.dsn":               redactClickHouse,
	"common.HttpSinkConfig.endpoint":                redactHTTP,
	"common.HttpMirrorSourceConfig.base_url":        redactHTTP,
	"common.OAuth2ClientCredentials.token_endpoint": redactHTTP,
}

func redactHTTP(raw string) string {
	if result, ok := redactHTTPURL(raw, 0); ok {
		return result
	}

	return sensitive.Marker
}

// Redact returns the public view while leaving the source message untouched.
func Redact[T proto.Message](message T) T { return sensitive.Redact(message, registry) }
