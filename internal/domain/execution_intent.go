package domain

import (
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
