package domain

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestExecutionIntentSources(t *testing.T) {
	t.Parallel()

	inline := &commonpb.Script{Plain: "inline", Vars: map[string]string{"amount": "10"}}
	ref := &raftcmdpb.NumscriptReference{Name: "transfer", Version: "latest"}
	postings := []*commonpb.Posting{{Source: "@world", Destination: "alice"}}

	for _, test := range []struct {
		name    string
		create  *raftcmdpb.CreateTransactionOrder
		execute *raftcmdpb.ExecuteNumscriptOrder
		source  ExecutionSource
	}{
		{
			name: "explicit postings",
			create: &raftcmdpb.CreateTransactionOrder{
				Postings: postings, Force: true, Reference: "explicit",
			},
			source: ExecutionPostings,
		},
		{
			name: "inline transaction",
			create: &raftcmdpb.CreateTransactionOrder{
				Script: inline, Force: true, Reference: "inline",
			},
			source: ExecutionInlineScript,
		},
		{
			name: "library transaction",
			create: &raftcmdpb.CreateTransactionOrder{
				NumscriptReference: ref,
			},
			source: ExecutionLibraryScript,
		},
		{
			name: "inline execution",
			execute: &raftcmdpb.ExecuteNumscriptOrder{
				Script: inline,
			},
			source: ExecutionInlineScript,
		},
		{
			name: "library execution",
			execute: &raftcmdpb.ExecuteNumscriptOrder{
				NumscriptReference: ref, Reference: "run",
			},
			source: ExecutionLibraryScript,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			var order executionOrder = test.execute
			apply := &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_ExecuteNumscript{ExecuteNumscript: test.execute},
			}
			if test.create != nil {
				order = test.create
				apply.Data = &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: test.create}
			}

			intent, ok := ExecutionIntentFor(apply)
			require.True(t, ok)
			require.Equal(t, test.source, intent.Source())
			require.Equal(t, order.GetReference(), intent.Reference)
			require.Equal(t, test.create.GetForce(), intent.Force)
			require.Equal(t, test.create.GetPostings(), intent.Postings)
		})
	}
}
