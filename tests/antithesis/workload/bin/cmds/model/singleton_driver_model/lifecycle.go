package main

import (
	"errors"
	"maps"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"
)

// The model's mirror source is deliberately unconfigured. The oracle models
// committed FSM orders but does not simulate worker source observations. A
// checked promotion with no observed head fails atomically in the FSM.
func isUnobservedMirrorPromotion(bulk oracle.Bulk, err error) bool {
	if status.Code(err) != codes.FailedPrecondition {
		return false
	}
	var info *errdetails.ErrorInfo
	for _, detail := range status.Convert(err).Details() {
		if candidate, ok := detail.(*errdetails.ErrorInfo); ok && candidate.GetReason() == domain.ErrReasonMirrorNotCaughtUp {
			info = candidate

			break
		}
	}
	if info == nil || info.GetMetadata()["cursor"] != "0" || info.GetMetadata()["sourceLogCount"] != "0" {
		return false
	}
	for _, req := range bulk.Requests {
		promote := req.GetPromoteLedger()
		if promote != nil && info.GetMetadata()["name"] == promote.GetLedger() {
			return true
		}
	}

	return false
}

// validateLifecycleLog checks the top-level payloads that carry no ledger-local
// log. An absent payload is never equivalent to a false maintenance toggle.
func validateLifecycleLog(req *servicepb.Request, expectedPreparedQuery, payload *commonpb.LogPayload) error {
	if expectedPreparedQuery != nil && !expectedPreparedQuery.EqualVT(payload) {
		return errors.New("prepared-query response does not match committed change")
	}

	switch r := req.GetType().(type) {
	case *servicepb.Request_CreateLedger:
		log := payload.GetCreateLedger()
		if log == nil || log.GetId() == 0 || log.GetCreatedAt() == nil || log.GetName() != r.CreateLedger.GetName() ||
			log.GetMode() != r.CreateLedger.GetMode() || !log.GetMirrorSource().EqualVT(r.CreateLedger.GetMirrorSource()) ||
			!log.GetMetadataSchema().EqualVT(lifecycleMetadataSchema(r.CreateLedger.GetInitialSchema())) ||
			!accountTypesEqual(log.GetAccountTypes(), r.CreateLedger.GetAccountTypes()) ||
			!maps.EqualFunc(log.GetMetadata(), r.CreateLedger.GetMetadata(), func(a, b *commonpb.MetadataValue) bool { return a.EqualVT(b) }) ||
			log.GetDefaultEnforcementMode() != r.CreateLedger.GetDefaultEnforcementMode() {
			return errors.New("create-ledger response does not match request")
		}
	case *servicepb.Request_DeleteLedger:
		log := payload.GetDeleteLedger()
		if log == nil || log.GetName() != r.DeleteLedger.GetName() || log.GetDeletedAt() == nil {
			return errors.New("delete-ledger response does not match request")
		}
	case *servicepb.Request_PromoteLedger:
		log := payload.GetPromoteLedger()
		if log == nil || log.GetName() != r.PromoteLedger.GetLedger() {
			return errors.New("promote-ledger response does not match request")
		}
	case *servicepb.Request_SetMaintenanceMode:
		log := payload.GetSetMaintenanceMode()
		if log == nil || log.GetEnabled() != r.SetMaintenanceMode.GetEnabled() {
			return errors.New("maintenance response does not match requested mode")
		}
	case *servicepb.Request_SaveLedgerMetadata:
		if log := payload.GetSavedLedgerMetadata(); log == nil || log.GetLedger() != r.SaveLedgerMetadata.GetLedger() {
			return errors.New("saved ledger metadata response names another ledger")
		}
	case *servicepb.Request_DeleteLedgerMetadata:
		log := payload.GetDeletedLedgerMetadata()
		if log == nil || log.GetLedger() != r.DeleteLedgerMetadata.GetLedger() || log.GetKey() != r.DeleteLedgerMetadata.GetKey() {
			return errors.New("deleted ledger metadata response does not match the request")
		}
	}

	return nil
}

func lifecycleMetadataSchema(commands []*commonpb.SetMetadataFieldTypeCommand) *commonpb.MetadataSchema {
	if len(commands) == 0 {
		return nil
	}
	schema := &commonpb.MetadataSchema{}
	for _, cmd := range commands {
		field := &commonpb.MetadataFieldSchema{Type: cmd.GetType()}
		switch cmd.GetTargetType() {
		case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
			if schema.AccountFields == nil {
				schema.AccountFields = map[string]*commonpb.MetadataFieldSchema{}
			}
			schema.AccountFields[cmd.GetKey()] = field
		case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
			if schema.TransactionFields == nil {
				schema.TransactionFields = map[string]*commonpb.MetadataFieldSchema{}
			}
			schema.TransactionFields[cmd.GetKey()] = field
		case commonpb.TargetType_TARGET_TYPE_LEDGER:
			if schema.LedgerFields == nil {
				schema.LedgerFields = map[string]*commonpb.MetadataFieldSchema{}
			}
			schema.LedgerFields[cmd.GetKey()] = field
		}
	}

	return schema
}

func accountTypesEqual(got, want map[string]*commonpb.AccountType) bool {
	if len(got) != len(want) {
		return false
	}
	for name, typ := range want {
		canonical := typ.CloneVT()
		canonical.Name = name
		if !got[name].EqualVT(canonical) {
			return false
		}
	}

	return true
}
