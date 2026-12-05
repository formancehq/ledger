package processing

import "github.com/formancehq/ledger/v3/internal/proto/commonpb"

// AuditMetadataSchemaView resolves declared fields of the isolated replay,
// including changes from previous successful orders in the same proposal.
type AuditMetadataSchemaView interface {
	LedgerMetadataField(ledger string, target commonpb.TargetType, key string) (commonpb.MetadataFieldSchemaReader, error)
}

// AuditMetadataSchemaScope is read-only. Schema writes are staged from
// accepted logs, never directly from handlers in the replay skip overlay.
type AuditMetadataSchemaScope interface {
	AuditMetadataSchema() AuditMetadataSchemaView
}
