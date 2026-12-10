package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestLoadConfigAuditIndexFields(t *testing.T) {
	t.Parallel()
	timestamp := readstore.AuditFieldBit(readstore.AuditFieldTimestamp)
	key := readstore.AuditFieldBit(readstore.AuditFieldIdempotencyKey)
	for _, tc := range []struct {
		name       string
		selections []string
		mask       byte
		badField   string
	}{
		{name: "default"},
		{name: "comma separated", selections: []string{"timestamp,idempotency_key"}, mask: timestamp | key},
		{name: "repeated", selections: []string{"timestamp", "idempotency_key,timestamp"}, mask: timestamp | key},
		{name: "sequence", selections: []string{"seq"}, badField: `"seq"`},
		{name: "unknown", selections: []string{"unknown"}, badField: `"unknown"`},
		{name: "explicit empty", selections: []string{""}, badField: `""`},
		{name: "multiline", selections: []string{"timestamp\nidempotency_key"}, badField: `"timestamp\nidempotency_key"`},
		{name: "multiline suffix after comma", selections: []string{"timestamp,idempotency_key\nunknown"}, badField: `"idempotency_key\nunknown"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cmd := NewRunCommand()
			args := []string{"--node-id", "1"}
			for _, selection := range tc.selections {
				args = append(args, "--disable-audit-index-fields="+selection)
			}
			require.NoError(t, cmd.ParseFlags(args))
			cfg, err := LoadConfig(t.Context(), cmd)
			if tc.badField != "" {
				require.ErrorContains(t, err, "unknown audit secondary index field "+tc.badField)

				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.mask, cfg.AuditIndexConfig.DisabledFields)
		})
	}
}
