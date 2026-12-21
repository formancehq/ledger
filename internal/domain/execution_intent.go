package domain

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// ExecutionSource identifies the input used to prepare a ledger execution.
type ExecutionSource uint8

const (
	ExecutionPostings ExecutionSource = iota
	ExecutionInlineScript
	ExecutionLibraryScript
)

// ExecutionIntent is a read-only view over a CreateTransaction or ExecuteNumscript
// payload. The protobuf messages, slices and maps belong to the original order.
type ExecutionIntent struct {
	allowsMetadataOnly bool
	Postings           []*commonpb.Posting
	Force              bool
	Script             *commonpb.Script
	NumscriptReference *raftcmdpb.NumscriptReference
	Timestamp          *commonpb.Timestamp
	Reference          string
	Metadata           map[string]*commonpb.MetadataValue
	AccountMetadata    map[string]*commonpb.MetadataMap
}

type executionOrder interface {
	GetScript() *commonpb.Script
	GetNumscriptReference() *raftcmdpb.NumscriptReference
	GetTimestamp() *commonpb.Timestamp
	GetReference() string
	GetMetadata() map[string]*commonpb.MetadataValue
	GetAccountMetadata() map[string]*commonpb.MetadataMap
}

func NewExecutionIntent(order executionOrder) ExecutionIntent {
	intent := ExecutionIntent{
		Script:             order.GetScript(),
		NumscriptReference: order.GetNumscriptReference(),
		Timestamp:          order.GetTimestamp(),
		Reference:          order.GetReference(),
		Metadata:           order.GetMetadata(),
		AccountMetadata:    order.GetAccountMetadata(),
	}
	if create, ok := order.(*raftcmdpb.CreateTransactionOrder); ok {
		intent.Postings = create.GetPostings()
		intent.Force = create.GetForce()
	}
	_, intent.allowsMetadataOnly = order.(*raftcmdpb.ExecuteNumscriptOrder)

	return intent
}

func ExecutionIntentFor(apply *raftcmdpb.LedgerApplyOrder) (ExecutionIntent, bool) {
	switch data := apply.GetData().(type) {
	case *raftcmdpb.LedgerApplyOrder_CreateTransaction:
		return NewExecutionIntent(data.CreateTransaction), true
	case *raftcmdpb.LedgerApplyOrder_ExecuteNumscript:
		return NewExecutionIntent(data.ExecuteNumscript), true
	default:
		return ExecutionIntent{}, false
	}
}

func (intent ExecutionIntent) Source() ExecutionSource {
	switch {
	case intent.NumscriptReference != nil:
		return ExecutionLibraryScript
	case len(intent.Postings) == 0 && intent.Script.GetPlain() != "":
		return ExecutionInlineScript
	default:
		return ExecutionPostings
	}
}

// PlanningSource preserves admission's handling of a nameless selector.
// The FSM still treats the presence of the selector as a library lookup.
func (intent ExecutionIntent) PlanningSource() ExecutionSource {
	if intent.NumscriptReference != nil && intent.NumscriptReference.GetName() == "" {
		intent.NumscriptReference = nil
	}

	return intent.Source()
}

// ValidateReference bounds the reference captured in any conflict failure.
func (intent ExecutionIntent) ValidateReference() SerializableError {
	if len(intent.Reference) > MaxTransactionReferenceLength {
		return ErrTransactionReferenceTooLong
	}

	return nil
}

// ReferenceConflictIsSkippable reports whether a conflicting reference can
// decide this order before preparation.
func (intent ExecutionIntent) ReferenceConflictIsSkippable(reasons []commonpb.ErrorReason) bool {
	return intent.Reference != "" && slices.Contains(reasons, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT)
}

// SkipsOnReferenceConflict applies the shared reference predicate to an order.
func SkipsOnReferenceConflict(order *raftcmdpb.Order) bool {
	apply := order.GetLedgerScoped().GetApply()
	intent, _ := ExecutionIntentFor(apply)

	return intent.ReferenceConflictIsSkippable(apply.GetSkippableReasons())
}

// ExecutionOutput is the part of a producer's result that determines whether
// it creates a transaction or updates account metadata only.
type ExecutionOutput struct {
	HasPostings            bool
	HasTransactionMetadata bool
	AccountMetadata        map[string]*commonpb.MetadataMap
}

type ExecutionResultKind uint8

const (
	ExecutionResultInvalid ExecutionResultKind = iota
	ExecutionResultTransaction
	ExecutionResultAccountMetadata
)

// ClassifyOutput is used after production. Prerequisites and validation of the
// produced values remain with the caller.
func (intent ExecutionIntent) ClassifyOutput(output ExecutionOutput) (ExecutionResultKind, Describable) {
	switch {
	case output.HasPostings:
		return ExecutionResultTransaction, nil
	case !intent.allowsMetadataOnly || (!hasAccountMetadataUpdates(output.AccountMetadata) && !hasAccountMetadataUpdates(intent.AccountMetadata)):
		return ExecutionResultInvalid, ErrEmptyTransaction
	case output.HasTransactionMetadata || len(intent.Metadata) > 0:
		return ExecutionResultInvalid, ErrMetadataOnlyTransactionMetadata
	case intent.Reference != "":
		return ExecutionResultInvalid, ErrMetadataOnlyReference
	default:
		return ExecutionResultAccountMetadata, nil
	}
}

func hasAccountMetadataUpdates(accountMetadata map[string]*commonpb.MetadataMap) bool {
	for _, metadata := range accountMetadata {
		if len(metadata.GetValues()) > 0 {
			return true
		}
	}

	return false
}
