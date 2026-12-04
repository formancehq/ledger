package proto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidInputURLMatchesIntegrationAdmissionShapes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		raw  string
		rule InputURLRule
		want bool
	}{
		{"NATS list", "nats://one:4222, tls://two:4222", InputURLRule{Schemes: []string{"nats", "tls", "ws", "wss"}, AllowEmptyHost: true, SplitCommas: true, TrimSpace: true}, true},
		{"NATS empty member", "nats://one,", InputURLRule{Schemes: []string{"nats"}, AllowEmptyHost: true, SplitCommas: true, TrimSpace: true}, false},
		{"ClickHouse host", "clickhouse://db:9000/ledger", InputURLRule{Schemes: []string{"clickhouse", "http", "https"}}, true},
		{"ClickHouse missing host", "clickhouse:///ledger", InputURLRule{Schemes: []string{"clickhouse"}}, false},
		{"PostgreSQL socket", "postgres:///ledger", InputURLRule{AllowEmptyHost: true}, true},
		{"PostgreSQL keyword", "host=db password=secret", InputURLRule{AllowEmptyHost: true}, false},
		{"HTTP mirror", "https://example.com/ledger", InputURLRule{Schemes: []string{"http", "https"}, ParseWithNetURL: true}, true},
		{"HTTP mirror opaque", "https:ledger", InputURLRule{Schemes: []string{"http", "https"}, ParseWithNetURL: true}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, ValidInputURL(tt.raw, tt.rule))
		})
	}
}
