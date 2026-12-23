package admission

import (
	"context"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
)

func wrapLedgerScoped(order *raftcmdpb.Order, ls *raftcmdpb.LedgerScopedOrder) {
	order.Type = &raftcmdpb.Order_LedgerScoped{LedgerScoped: ls}
}

// wrapSystemScoped sets order.Type to a SystemScopedOrder wrapper carrying
// the given payload variant.
func wrapSystemScoped(order *raftcmdpb.Order, ss *raftcmdpb.SystemScopedOrder) {
	order.Type = &raftcmdpb.Order_SystemScoped{SystemScoped: ss}
}

func (a *Admission) requestToOrder(ctx context.Context, req *servicepb.Request, batchSig *signaturepb.SignedApplyBatch) (*raftcmdpb.Order, error) {
	order := &raftcmdpb.Order{}
	if update, ok := req.GetType().(*servicepb.Request_UpdatePreparedQuery); ok {
		if update.UpdatePreparedQuery == nil || update.UpdatePreparedQuery.Target == nil {
			return nil, domain.ErrPreparedQueryTargetRequired
		}
	}

	if create := req.GetCreateIndex(); create.GetLedger() == "" && create.GetControllerId() != "" {
		return nil, bucketIndexControllerIDUnsupported{}
	}

	if apply, ok := req.GetType().(*servicepb.Request_Apply); ok {
		if err := a.applyRequestToOrder(ctx, order, apply.Apply); err != nil {
			return nil, err
		}
	} else if !a.ledgerRequestToOrder(order, req) && !a.systemRequestToOrder(order, req, batchSig) {
		return nil, fmt.Errorf("unsupported request type: %T", req.GetType())
	}
	// Validate storage-safety invariants (null bytes in ledger names, metadata keys, etc.)
	if err := validateOrder(order); err != nil {
		return nil, err
	}

	return order, nil
}

// applyRequestToOrder handles Apply's admission checks before wrapping its
// action. convertApplyRequest retains the action-level protobuf mapping.
func (a *Admission) applyRequestToOrder(ctx context.Context, order *raftcmdpb.Order, apply *servicepb.LedgerApplyRequest) error {
	// Validate and extract the per-order skippable_reasons opt-in
	// from the public payload BEFORE constructing the raft Order, so
	// a bad whitelist gets a clear admission rejection instead of a
	// silent FSM-side defense.
	skippable, err := extractSkippableReasonsFromApply(apply)
	if err != nil {
		return err
	}

	applyOrder, err := a.convertApplyRequest(ctx, apply)
	if err != nil {
		return err
	}

	applyOrder.SkippableReasons = skippable

	wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
		Ledger: apply.GetLedger(),
		Payload: &raftcmdpb.LedgerScopedOrder_Apply{
			Apply: applyOrder,
		},
	})

	return nil
}

// ledgerRequestToOrder handles ledger-scoped requests other than Apply.
func (a *Admission) ledgerRequestToOrder(order *raftcmdpb.Order, req *servicepb.Request) bool {
	switch reqType := req.GetType().(type) {
	case *servicepb.Request_CreateLedger:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.CreateLedger.GetName(),
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
				CreateLedger: &raftcmdpb.CreateLedgerOrder{
					InitialSchema:          reqType.CreateLedger.GetInitialSchema(),
					Metadata:               reqType.CreateLedger.GetMetadata(),
					Mode:                   reqType.CreateLedger.GetMode(),
					MirrorSource:           reqType.CreateLedger.GetMirrorSource(),
					AccountTypes:           reqType.CreateLedger.GetAccountTypes(),
					DefaultEnforcementMode: reqType.CreateLedger.GetDefaultEnforcementMode(),
				},
			},
		})
	case *servicepb.Request_DeleteLedger:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.DeleteLedger.GetName(),
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedger{
				DeleteLedger: &raftcmdpb.DeleteLedgerOrder{},
			},
		})
	case *servicepb.Request_PromoteLedger:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.PromoteLedger.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_PromoteLedger{
				PromoteLedger: &raftcmdpb.PromoteLedgerOrder{},
			},
		})
	case *servicepb.Request_CreatePreparedQuery:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.CreatePreparedQuery.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{
				CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{
					Query: reqType.CreatePreparedQuery.GetQuery(),
				},
			},
		})
	case *servicepb.Request_UpdatePreparedQuery:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.UpdatePreparedQuery.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery{
				UpdatePreparedQuery: &raftcmdpb.UpdatePreparedQueryOrder{
					Name:   reqType.UpdatePreparedQuery.GetName(),
					Filter: reqType.UpdatePreparedQuery.GetFilter(),
					Target: reqType.UpdatePreparedQuery.GetTarget(),
				},
			},
		})
	case *servicepb.Request_DeletePreparedQuery:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.DeletePreparedQuery.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_DeletePreparedQuery{
				DeletePreparedQuery: &raftcmdpb.DeletePreparedQueryOrder{
					Name: reqType.DeletePreparedQuery.GetName(),
				},
			},
		})
	case *servicepb.Request_SetMetadataFieldType:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.SetMetadataFieldType.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_SetMetadataFieldType{
						SetMetadataFieldType: &raftcmdpb.SetMetadataFieldTypeOrder{
							TargetType: reqType.SetMetadataFieldType.GetTargetType(),
							Key:        reqType.SetMetadataFieldType.GetKey(),
							Type:       reqType.SetMetadataFieldType.GetType(),
						},
					},
				},
			},
		})
	case *servicepb.Request_RemoveMetadataFieldType:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.RemoveMetadataFieldType.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_RemoveMetadataFieldType{
						RemoveMetadataFieldType: &raftcmdpb.RemoveMetadataFieldTypeOrder{
							TargetType: reqType.RemoveMetadataFieldType.GetTargetType(),
							Key:        reqType.RemoveMetadataFieldType.GetKey(),
						},
					},
				},
			},
		})
	case *servicepb.Request_CreateIndex:
		if reqType.CreateIndex.GetLedger() == "" {
			wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
				Payload: &raftcmdpb.SystemScopedOrder_CreateBucketIndex{
					CreateBucketIndex: &raftcmdpb.CreateIndexOrder{Id: reqType.CreateIndex.GetId()},
				},
			})

			break
		}
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.CreateIndex.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_CreateIndex{CreateIndex: &raftcmdpb.CreateIndexOrder{
						Id:           reqType.CreateIndex.GetId(),
						ControllerId: reqType.CreateIndex.GetControllerId(),
					}},
				},
			},
		})
	case *servicepb.Request_DropIndex:
		if reqType.DropIndex.GetLedger() == "" {
			wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
				Payload: &raftcmdpb.SystemScopedOrder_DropBucketIndex{
					DropBucketIndex: &raftcmdpb.DropIndexOrder{Id: reqType.DropIndex.GetId()},
				},
			})

			break
		}
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.DropIndex.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_DropIndex{DropIndex: &raftcmdpb.DropIndexOrder{
						Id: reqType.DropIndex.GetId(),
					}},
				},
			},
		})
	case *servicepb.Request_SaveNumscript:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.SaveNumscript.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_SaveNumscript{
				SaveNumscript: &raftcmdpb.SaveNumscriptOrder{
					Name:        reqType.SaveNumscript.GetName(),
					Content:     reqType.SaveNumscript.GetContent(),
					Version:     reqType.SaveNumscript.GetVersion(),
					Description: reqType.SaveNumscript.GetDescription(),
				},
			},
		})
	case *servicepb.Request_AddAccountType:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.AddAccountType.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{
						AddAccountType: &raftcmdpb.AddAccountTypeOrder{
							AccountType: reqType.AddAccountType.GetAccountType(),
						},
					},
				},
			},
		})
	case *servicepb.Request_RemoveAccountType:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.RemoveAccountType.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_RemoveAccountType{
						RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{
							Name: reqType.RemoveAccountType.GetName(),
						},
					},
				},
			},
		})
	case *servicepb.Request_SetDefaultEnforcementMode:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.SetDefaultEnforcementMode.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{
				Apply: &raftcmdpb.LedgerApplyOrder{
					Data: &raftcmdpb.LedgerApplyOrder_UpdateDefaultEnforcementMode{
						UpdateDefaultEnforcementMode: &raftcmdpb.UpdateDefaultEnforcementModeOrder{
							EnforcementMode: reqType.SetDefaultEnforcementMode.GetEnforcementMode(),
						},
					},
				},
			},
		})
	case *servicepb.Request_SaveLedgerMetadata:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.SaveLedgerMetadata.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata{
				SaveLedgerMetadata: &raftcmdpb.SaveLedgerMetadataOrder{
					Metadata: reqType.SaveLedgerMetadata.GetMetadata(),
				},
			},
		})
	case *servicepb.Request_DeleteLedgerMetadata:
		wrapLedgerScoped(order, &raftcmdpb.LedgerScopedOrder{
			Ledger: reqType.DeleteLedgerMetadata.GetLedger(),
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedgerMetadata{
				DeleteLedgerMetadata: &raftcmdpb.DeleteLedgerMetadataOrder{
					Key: reqType.DeleteLedgerMetadata.GetKey(),
				},
			},
		})
	default:
		return false
	}

	return true
}

// systemRequestToOrder handles cluster-wide requests. Signing-key parentage
// comes from the batch signature.
func (a *Admission) systemRequestToOrder(order *raftcmdpb.Order, req *servicepb.Request, batchSig *signaturepb.SignedApplyBatch) bool {
	switch reqType := req.GetType().(type) {
	case *servicepb.Request_RegisterSigningKey:
		var parentKeyID string
		if batchSig != nil {
			parentKeyID = batchSig.GetKeyId()
		}

		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{
				RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{
					KeyId:       reqType.RegisterSigningKey.GetKeyId(),
					PublicKey:   reqType.RegisterSigningKey.GetPublicKey(),
					Algorithm:   reqType.RegisterSigningKey.GetAlgorithm(),
					ParentKeyId: parentKeyID,
				},
			},
		})
	case *servicepb.Request_RevokeSigningKey:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RevokeSigningKey{
				RevokeSigningKey: &raftcmdpb.RevokeSigningKeyOrder{
					KeyId:   reqType.RevokeSigningKey.GetKeyId(),
					Cascade: reqType.RevokeSigningKey.GetCascade(),
				},
			},
		})
	case *servicepb.Request_SetSigningConfig:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_SetSigningConfig{
				SetSigningConfig: &raftcmdpb.SetSigningConfigOrder{
					RequireSignatures: reqType.SetSigningConfig.GetRequireSignatures(),
				},
			},
		})
	case *servicepb.Request_AddEventsSink:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_AddEventsSink{
				AddEventsSink: &raftcmdpb.AddEventsSinkOrder{
					Config: reqType.AddEventsSink.GetConfig(),
				},
			},
		})

	case *servicepb.Request_RemoveEventsSink:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_RemoveEventsSink{
				RemoveEventsSink: &raftcmdpb.RemoveEventsSinkOrder{
					Name:         reqType.RemoveEventsSink.GetName(),
					ControllerId: reqType.RemoveEventsSink.GetControllerId(),
				},
			},
		})

	case *servicepb.Request_SetMaintenanceMode:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_SetMaintenanceMode{
				SetMaintenanceMode: &raftcmdpb.SetMaintenanceModeOrder{
					Enabled: reqType.SetMaintenanceMode.GetEnabled(),
				},
			},
		})
	case *servicepb.Request_CreateQueryCheckpoint:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint{
				CreateQueryCheckpoint: &raftcmdpb.CreateQueryCheckpointOrder{},
			},
		})
	case *servicepb.Request_DeleteQueryCheckpoint:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_DeleteQueryCheckpoint{
				DeleteQueryCheckpoint: &raftcmdpb.DeleteQueryCheckpointOrder{
					CheckpointId: reqType.DeleteQueryCheckpoint.GetCheckpointId(),
				},
			},
		})
	case *servicepb.Request_SetQueryCheckpointSchedule:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_SetQueryCheckpointSchedule{
				SetQueryCheckpointSchedule: &raftcmdpb.SetQueryCheckpointScheduleOrder{
					Cron: reqType.SetQueryCheckpointSchedule.GetCron(),
				},
			},
		})
	case *servicepb.Request_DeleteQueryCheckpointSchedule:
		wrapSystemScoped(order, &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_DeleteQueryCheckpointSchedule{
				DeleteQueryCheckpointSchedule: &raftcmdpb.DeleteQueryCheckpointScheduleOrder{},
			},
		})
	default:
		return false
	}

	return true
}

// convertApplyRequest converts a servicepb.LedgerApplyRequest to a
// raftcmdpb.LedgerApplyOrder payload. The ledger name lives on the
// surrounding LedgerScopedOrder wrapper; callers must set it there.
func (a *Admission) convertApplyRequest(ctx context.Context, apply *servicepb.LedgerApplyRequest) (*raftcmdpb.LedgerApplyOrder, error) {
	order := &raftcmdpb.LedgerApplyOrder{}

	switch data := apply.GetAction().GetData().(type) {
	case *servicepb.LedgerAction_CreateTransaction:
		ct := data.CreateTransaction
		script := ct.GetScript()

		var numscriptRef *raftcmdpb.NumscriptReference

		// ScriptReference validation: reject if both script content and reference are set.
		// Content resolution is deferred to prepareOrderEffects.
		if ct.GetScriptReference() != nil {
			if script != nil && script.GetPlain() != "" {
				return nil, &domain.BusinessError{
					Err: domain.ErrScriptAndReferenceConflict,
				}
			}

			// Preserve the variables on the accepted order.
			script = &commonpb.Script{
				Vars: ct.GetScriptReference().GetVars(),
			}

			numscriptRef = &raftcmdpb.NumscriptReference{
				Name:    ct.GetScriptReference().GetName(),
				Version: ct.GetScriptReference().GetVersion(),
				Vars:    ct.GetScriptReference().GetVars(),
			}
		}

		order.Data = &raftcmdpb.LedgerApplyOrder_CreateTransaction{
			CreateTransaction: &raftcmdpb.CreateTransactionOrder{
				Postings:           ct.GetPostings(),
				Script:             script,
				Timestamp:          ct.GetTimestamp(),
				Reference:          ct.GetReference(),
				Metadata:           ct.GetMetadata(),
				AccountMetadata:    ct.GetAccountMetadata(),
				Force:              ct.GetForce(),
				NumscriptReference: numscriptRef,
			},
		}
	case *servicepb.LedgerAction_ExecuteNumscript:
		execution := data.ExecuteNumscript
		if execution.GetScript() != nil && execution.GetScriptReference() != nil {
			return nil, &domain.BusinessError{Err: domain.ErrScriptAndReferenceConflict}
		}
		var ref *raftcmdpb.NumscriptReference
		if source := execution.GetScriptReference(); source != nil {
			ref = &raftcmdpb.NumscriptReference{Name: source.GetName(), Version: source.GetVersion(), Vars: source.GetVars()}
		}
		order.Data = &raftcmdpb.LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: &raftcmdpb.ExecuteNumscriptOrder{
			Script: execution.GetScript(), NumscriptReference: ref, Timestamp: execution.GetTimestamp(),
			Metadata: execution.GetMetadata(), AccountMetadata: execution.GetAccountMetadata(),
			Reference: execution.GetReference(),
		}}
	case *servicepb.LedgerAction_AddMetadata:
		order.Data = &raftcmdpb.LedgerApplyOrder_AddMetadata{
			AddMetadata: &raftcmdpb.SaveMetadataOrder{
				Target:   data.AddMetadata.GetTarget(),
				Metadata: data.AddMetadata.GetMetadata(),
			},
		}
	case *servicepb.LedgerAction_DeleteMetadata:
		order.Data = &raftcmdpb.LedgerApplyOrder_DeleteMetadata{
			DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{
				Target: data.DeleteMetadata.GetTarget(),
				Key:    data.DeleteMetadata.GetKey(),
			},
		}
	case *servicepb.LedgerAction_AddAccountType:
		order.Data = &raftcmdpb.LedgerApplyOrder_AddAccountType{
			AddAccountType: &raftcmdpb.AddAccountTypeOrder{
				AccountType: data.AddAccountType.GetAccountType(),
			},
		}
	case *servicepb.LedgerAction_RemoveAccountType:
		order.Data = &raftcmdpb.LedgerApplyOrder_RemoveAccountType{
			RemoveAccountType: &raftcmdpb.RemoveAccountTypeOrder{
				Name: data.RemoveAccountType.GetName(),
			},
		}
	case *servicepb.LedgerAction_SetDefaultEnforcementMode:
		order.Data = &raftcmdpb.LedgerApplyOrder_UpdateDefaultEnforcementMode{
			UpdateDefaultEnforcementMode: &raftcmdpb.UpdateDefaultEnforcementModeOrder{
				EnforcementMode: data.SetDefaultEnforcementMode.GetEnforcementMode(),
			},
		}
	case *servicepb.LedgerAction_RevertTransaction:
		txID, err := a.resolveRevertTarget(ctx, apply.GetLedger(), data.RevertTransaction)
		if err != nil {
			return nil, err
		}

		revert := &raftcmdpb.RevertTransactionOrder{
			TransactionId:   txID,
			Force:           data.RevertTransaction.GetForce(),
			AtEffectiveDate: data.RevertTransaction.GetAtEffectiveDate(),
			Metadata:        data.RevertTransaction.GetMetadata(),
		}

		order.Data = &raftcmdpb.LedgerApplyOrder_RevertTransaction{RevertTransaction: revert}
	default:
		return nil, fmt.Errorf("unsupported apply data type: %T", apply.GetAction().GetData())
	}

	return order, nil
}

func (a *Admission) requestsToOrders(ctx context.Context, reqs []*servicepb.Request, batchSig *signaturepb.SignedApplyBatch) ([]*raftcmdpb.Order, error) {
	orders := make([]*raftcmdpb.Order, len(reqs))

	for i, req := range reqs {
		order, err := a.requestToOrder(ctx, req, batchSig)
		if err != nil {
			return nil, fmt.Errorf("converting request %d: %w", i, err)
		}

		orders[i] = order
	}

	if state.ClassifyCheckpointOrderPosition(orders) == state.CheckpointOrderInvalid {
		return nil, ErrCheckpointOrderNotLast
	}

	return orders, nil
}

// resolveRevertTarget returns the target transaction id of a Revert action.
func (a *Admission) resolveRevertTarget(_ context.Context, _ string, payload *servicepb.RevertTransactionPayload) (uint64, error) {
	id := payload.GetTransactionId()
	if id == 0 {
		return 0, &domain.BusinessError{Err: domain.ErrTransactionTargetMissing}
	}

	return id, nil
}
