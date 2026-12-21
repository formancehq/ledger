package state

import (
	"fmt"
	"testing"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Measures the extra FSM work after posting processing, with all incarnation
// values already in the cache. It deliberately excludes the existing posting
// processor and Pebble commit so the new cost is visible on its own.
func BenchmarkFinalizeAccountOrderHot(b *testing.B) {
	for _, accounts := range []int{2, 20, 100} {
		b.Run(fmt.Sprintf("accounts=%d", accounts), func(b *testing.B) {
			c, err := cache.New(1000, nil)
			if err != nil {
				b.Fatal(err)
			}
			registry := NewStateRegistry(c, attributes.New())
			ws := NewWriteSet(&Machine{Registry: registry, State: &FSMState{}})
			date := &commonpb.Timestamp{Data: 1}
			ledger := domain.LedgerKey{Name: "ledger"}
			ledgerID, ledgerTag := attributes.MakeKey(ledger.Bytes())
			c.Ledgers.Put(ledgerID, attributes.Entry[*commonpb.LedgerInfo]{Tag: ledgerTag, Data: &commonpb.LedgerInfo{Name: ledger.Name}})
			plan := &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{declareTestPlan(ledgerID, dal.SubAttrLedger)}}
			keys := make([]domain.VolumeKey, accounts)
			postings := make([]*commonpb.Posting, accounts)
			for i := range keys {
				account := domain.AccountKey{LedgerName: "ledger", Account: fmt.Sprintf("account:%d", i)}
				keys[i] = domain.NewVolumeKey(account.LedgerName, account.Account, "USD/2", "")
				id, tag := attributes.MakeKey(account.Bytes())
				volumeID, _ := attributes.MakeKey(keys[i].Bytes())
				plan.Attributes = append(plan.Attributes, declareTestPlan(id, dal.SubAttrAccountIncarnation), declareTestPlan(volumeID, dal.SubAttrVolume))
				postings[i] = &commonpb.Posting{Source: account.Account, Destination: account.Account, Asset: "USD/2"}
				c.AccountIncarnations.Put(id, attributes.Entry[*commonpb.AccountIncarnation]{Tag: tag, Data: &commonpb.AccountIncarnation{}})
			}
			factory := NewScopeFactory(ws, plan, logging.FromContext(logging.TestingContext()), nil, 42)
			scope, err := factory.NewProposalScope()
			if err != nil {
				b.Fatal(err)
			}
			log := &commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
				LedgerName: ledger.Name,
				Log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransaction{
					Transaction: &commonpb.Transaction{Timestamp: date, Postings: postings},
				}}}},
			}}}}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				ws.Reset(date)
				ws.BeginOrder(0)
				for _, key := range keys {
					ws.Volumes().Put(key, &raftcmdpb.VolumePair{})
				}
				if err := ws.FinalizeAccountOrder(scope, 0, log); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
