// Package publicconfig projects connector configuration into detached public views.
package publicconfig

import (
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/pkg/publicconfig/clickhouse"
	"github.com/formancehq/ledger/v3/internal/pkg/publicconfig/http"
	"github.com/formancehq/ledger/v3/internal/pkg/publicconfig/nats"
	"github.com/formancehq/ledger/v3/internal/pkg/publicconfig/postgres"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

// registry assembles the field declarations supplied by each format owner.
var registry = assembleRegistry()

func assembleRegistry() sensitive.Registry {
	registry := sensitive.Registry{}
	for _, fields := range []sensitive.Registry{
		postgres.Registry(), nats.Registry(), clickhouse.Registry(), http.Registry(),
	} {
		for field, strategy := range fields {
			registry[field] = strategy
		}
	}
	return registry
}

// Redact returns the public view while leaving the source message untouched.
func Redact[T proto.Message](message T) T { return sensitive.Redact(message, registry) }
