package admission

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

const duplicateStaticScript = `vars { account $user }
send [USD/2 100] (
	source = @world
	destination = $user
)`

// duplicateReadingScript reads one metadata value and one balance.
const duplicateReadingScript = `vars {
	account $user
	account $fees = meta(@cfg, "fees")
}
send [USD/2 100] (
	source = @bank
	destination = {
		10% to $fees
		remaining to $user
	}
)`

// BenchmarkAdmitScriptedDuplicateBatch resubmits a batch whose scripted
// transactions all skip on their committed transaction reference, each with
// its own destination account. admission-ns/op excludes the synchronous apply;
// proposal-bytes is the encoded proposal. The local transport has the limits
// of BenchmarkAdmitMetadataPolicyReplay.
func BenchmarkAdmitScriptedDuplicateBatch(b *testing.B) {
	for _, script := range []struct{ name, text string }{
		{"static", duplicateStaticScript},
		{"reads", duplicateReadingScript},
	} {
		for _, size := range []int{1, 10, 50, 200} {
			b.Run(fmt.Sprintf("%s/orders=%d", script.name, size), func(b *testing.B) {
				h := newMetadataReplayHarness(b)
				ctx := attributedTestContext(context.Background())

				funding := &servicepb.CreateTransactionPayload{
					Postings: []*commonpb.Posting{{Source: "world", Destination: "bank", Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(1_000_000)}},
					AccountMetadata: map[string]*commonpb.MetadataMap{
						"cfg": {Values: map[string]*commonpb.MetadataValue{"fees": metadataStringValue("fees")}},
					},
				}
				_, err := h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate("", false, funding)))
				require.NoError(b, err)

				requests := make([]*servicepb.Request, size)
				for i := range requests {
					requests[i] = skipReplayCreate(fmt.Sprintf("ref-%d", i), true, &servicepb.CreateTransactionPayload{
						Script: &commonpb.Script{Plain: script.text, Vars: map[string]string{"user": fmt.Sprintf("users:%d", i)}},
					})
				}
				batch := numscriptReplayBatch("", requests...)
				created, err := h.admission.Admit(ctx, batch)
				require.NoError(b, err)
				require.Len(b, created.Logs, size)
				require.NotNil(b, created.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction())

				var (
					applying      time.Time
					applied       time.Duration
					proposalBytes int
				)
				h.beforeApply = func(*raftcmdpb.Proposal) { applying = time.Now() }
				h.afterApply = func(p *raftcmdpb.Proposal) {
					applied += time.Since(applying)
					proposalBytes = proto.Size(p)
					h.proposals = nil
				}

				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					skipped, err := h.admission.Admit(ctx, batch)
					require.NoError(b, err)
					require.NotNil(b, skipped.Logs[size-1].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped())
				}
				b.ReportMetric(float64(b.Elapsed()-applied)/float64(b.N), "admission-ns/op")
				b.ReportMetric(float64(proposalBytes), "proposal-bytes")
			})
		}
	}
}
