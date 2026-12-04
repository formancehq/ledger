package auditreplay

import (
	"fmt"
	"iter"

	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type auditMetadataSchemaKey struct {
	ledger string
	target commonpb.TargetType
	name   string
}

type auditMetadataFieldUpdate struct {
	Ledger     string
	Target     commonpb.TargetType
	Name       string
	Definition *commonpb.MetadataFieldSchema // nil removes the row
}

type auditReplayMetadataSchema interface {
	processing.AuditMetadataSchemaView
	StageMetadataFields(*dal.WriteSession, iter.Seq[auditMetadataFieldUpdate]) error
}

func (s *auditReplayScope) AuditMetadataSchema() processing.AuditMetadataSchemaView {
	if s.metadataSchema == nil {
		return nil
	}

	return s
}

func (s *auditReplayScope) LedgerMetadataField(ledger string, target commonpb.TargetType, key string) (commonpb.MetadataFieldSchemaReader, error) {
	if definition, changed := s.metadataChanges[auditMetadataSchemaKey{ledger, target, key}]; changed {
		if definition == nil {
			return nil, nil
		}

		return definition.AsReader(), nil
	}

	return s.metadataSchema.LedgerMetadataField(ledger, target, key)
}

func (s *auditReplayScope) absorbMetadataFields(log *commonpb.Log) {
	if s.metadataSchema == nil {
		return
	}
	payload := log.GetPayload()
	if created := payload.GetCreateLedger(); created != nil {
		schema := created.GetMetadataSchema()
		for key, field := range schema.GetAccountFields() {
			s.recordMetadataField(created.GetName(), commonpb.TargetType_TARGET_TYPE_ACCOUNT, key, field)
		}
		for key, field := range schema.GetTransactionFields() {
			s.recordMetadataField(created.GetName(), commonpb.TargetType_TARGET_TYPE_TRANSACTION, key, field)
		}
		for key, field := range schema.GetLedgerFields() {
			s.recordMetadataField(created.GetName(), commonpb.TargetType_TARGET_TYPE_LEDGER, key, field)
		}

		return
	}
	apply := payload.GetApply()
	data := apply.GetLog().GetData()
	if set := data.GetSetMetadataFieldType(); set != nil {
		s.recordMetadataField(apply.GetLedgerName(), set.GetTargetType(), set.GetKey(), &commonpb.MetadataFieldSchema{Type: set.GetType()})
	} else if removed := data.GetRemovedMetadataFieldType(); removed != nil {
		s.recordMetadataField(apply.GetLedgerName(), removed.GetTargetType(), removed.GetKey(), nil)
	}
}

func (s *auditReplayScope) recordMetadataField(ledger string, target commonpb.TargetType, key string, definition *commonpb.MetadataFieldSchema) {
	switch target {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT, commonpb.TargetType_TARGET_TYPE_TRANSACTION, commonpb.TargetType_TARGET_TYPE_LEDGER:
		if s.metadataChanges == nil {
			s.metadataChanges = make(map[auditMetadataSchemaKey]*commonpb.MetadataFieldSchema)
		}
		s.metadataChanges[auditMetadataSchemaKey{ledger, target, key}] = definition
	}
}

func (s *auditReplayScope) stageMetadataFields(batch *dal.WriteSession) error {
	if len(s.metadataChanges) == 0 {
		return nil
	}
	err := s.metadataSchema.StageMetadataFields(batch, func(yield func(auditMetadataFieldUpdate) bool) {
		for key, definition := range s.metadataChanges {
			if !yield(auditMetadataFieldUpdate{Ledger: key.ledger, Target: key.target, Name: key.name, Definition: definition}) {
				return
			}
		}
	})
	if err != nil {
		return fmt.Errorf("staging audit replay metadata schema: %w", err)
	}

	return nil
}
