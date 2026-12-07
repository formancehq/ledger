// Package publicconfig projects connector configuration into detached public views.
package publicconfig

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
)

// Service holds the strategies supplied by configuration owners. It is built
// once at startup and shared with public read boundaries.
type Service struct {
	strategies sensitive.Registry
}

// NewService assembles owner registrations. Duplicate fields indicate an
// ambiguous policy and must fail at construction rather than depend on order.
func NewService(registries ...sensitive.Registry) *Service {
	strategies := make(sensitive.Registry)
	for _, registry := range registries {
		for field, strategy := range registry {
			if strategy == nil {
				panic(fmt.Sprintf("nil redaction strategy for %s", field))
			}
			if _, exists := strategies[field]; exists {
				panic(fmt.Sprintf("duplicate redaction strategy for %s", field))
			}
			strategies[field] = strategy
		}
	}

	return &Service{strategies: strategies}
}

// Redact returns a public view while leaving the source message untouched.
// A missing service still masks every annotated URL in full.
func Redact[T proto.Message](service *Service, message T) T {
	if service == nil {
		return sensitive.Redact(message, nil)
	}

	return sensitive.Redact(message, service.strategies)
}
