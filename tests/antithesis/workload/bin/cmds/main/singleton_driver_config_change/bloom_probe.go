package main

import (
	"context"
	"fmt"
	"log"
	"math/big"
	"sync"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
)

const (
	probeWriters       = 4
	probeWritePause    = 100 * time.Millisecond
	probeErrorPause    = 500 * time.Millisecond
	probeTail          = 15 * time.Second
	probeRecent        = 600
	probeFirstAmount   = 10
	probeSecondAmount  = 5
	probeAsset         = "COIN"
	probeMetadataKey   = "dst"
	probeRotations     = 3
	probeEvictWait     = 5 * time.Minute
	probeBarrierStride = 10
)

// bloomProbe credits fresh accounts (with account metadata) while a policy
// change rebuilds the Bloom filters, so some writes are applied but not yet
// committed when the rebuild's population scans the store. A filter that
// misses such an account suppresses the cold preload of its next write once
// the account has left the cache: the volume restarts from zero and its
// metadata reads as absent. verify drives exactly that next write.
type bloomProbe struct {
	ledger string
	round  uint64
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	recent   []string
	next     int
	stopOnce sync.Once
}

func startBloomProbe(ctx context.Context, client servicepb.BucketServiceClient, ledger string) *bloomProbe {
	writeCtx, cancel := context.WithCancel(ctx)
	p := &bloomProbe{
		ledger: ledger,
		round:  internal.Rand().Uint64() % 1_000_000_000,
		cancel: cancel,
		recent: make([]string, 0, probeRecent),
	}
	for w := range probeWriters {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.write(writeCtx, client, w)
		}()
	}

	return p
}

func (p *bloomProbe) write(ctx context.Context, client servicepb.BucketServiceClient, worker int) {
	for n := 0; ctx.Err() == nil; n++ {
		account := fmt.Sprintf("cc:bloom:%d:%d:%d", p.round, worker, n)
		pause := probeWritePause
		_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
			Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
				Ledger: p.ledger,
				Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
					CreateTransaction: &servicepb.CreateTransactionPayload{
						Postings: []*commonpb.Posting{commonpb.NewPosting("world", account, probeAsset, big.NewInt(probeFirstAmount))},
						// A retried write that had committed conflicts instead of crediting twice.
						Reference: account,
						AccountMetadata: map[string]*commonpb.MetadataMap{account: {Values: map[string]*commonpb.MetadataValue{
							probeMetadataKey: commonpb.NewStringValue(account),
						}}},
						Force: true,
					},
				}},
			}},
		}))
		if err == nil {
			p.record(account)
		} else {
			// An ambiguous outcome may or may not have committed, so its
			// account has no known expected volume and is not tracked.
			pause = probeErrorPause
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
	}
}

// record keeps the most recent committed accounts: the ones written around the
// policy apply are the ones that can race the rebuild.
func (p *bloomProbe) record(account string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.recent) < probeRecent {
		p.recent = append(p.recent, account)

		return
	}
	p.recent[p.next] = account
	p.next = (p.next + 1) % probeRecent
}

func (p *bloomProbe) stop() {
	p.stopOnce.Do(func() {
		p.cancel()
		p.wg.Wait()
	})
}

// stopAfterTail keeps writing briefly after the leader applied the policy, so
// followers that apply it later also rebuild under in-flight writes.
func (p *bloomProbe) stopAfterTail(ctx context.Context) {
	select {
	case <-time.After(probeTail):
	case <-ctx.Done():
	}
	p.stop()
}

func (p *bloomProbe) accounts() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]string(nil), p.recent...)
}

func (p *bloomProbe) verify(ctx context.Context, client servicepb.BucketServiceClient, rotationThreshold uint64, details internal.Details) {
	p.stop()
	accounts := p.accounts()
	if len(accounts) == 0 || rotationThreshold == 0 {
		return
	}
	details = details.With(internal.Details{"probeLedger": p.ledger, "probeRound": p.round, "probeAccounts": len(accounts)})
	if !p.evict(ctx, client, rotationThreshold) {
		log.Printf("config-change: bloom probe could not advance the log past the cache horizon")

		return
	}
	assert.Reachable("config-change bloom probe evicted its accounts", details)

	for _, account := range accounts {
		if ctx.Err() != nil {
			return
		}
		p.recredit(ctx, client, account, details.With(internal.Details{"account": account}))
	}
}

// evict commits writes until the Raft log advanced probeRotations cache
// generations past the probe writes, so every probe account was rotated out
// of every node's cache and its next write preloads cold.
func (p *bloomProbe) evict(ctx context.Context, client servicepb.BucketServiceClient, rotationThreshold uint64) bool {
	ctx, cancel := context.WithTimeout(ctx, probeEvictWait)
	defer cancel()

	start, err := client.Barrier(ctx, &servicepb.BarrierRequest{})
	if err != nil {
		return false
	}
	target := start.GetCommitIndex() + probeRotations*rotationThreshold
	filler := fmt.Sprintf("cc:bloom:%d:filler", p.round)
	for n := 0; ctx.Err() == nil; n++ {
		if n%probeBarrierStride == 0 {
			barrier, err := client.Barrier(ctx, &servicepb.BarrierRequest{})
			if err == nil && barrier.GetCommitIndex() >= target {
				return true
			}
		}
		// Filler writes only advance the Raft log; their outcome is irrelevant.
		_, _ = client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
			Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
				Ledger: p.ledger,
				Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
					CreateTransaction: &servicepb.CreateTransactionPayload{
						Postings: []*commonpb.Posting{commonpb.NewPosting("world", filler, probeAsset, big.NewInt(1))},
						Force:    true,
					},
				}},
			}},
		}))
	}

	return false
}

// recredit credits the account through a Numscript that resolves the
// destination from the account's own metadata: a hidden metadata key fails
// the script, a lost volume membership restarts the cumulative input.
func (p *bloomProbe) recredit(ctx context.Context, client servicepb.BucketServiceClient, account string, details internal.Details) {
	_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", &servicepb.Request{
		Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
			Ledger: p.ledger,
			Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
				CreateTransaction: &servicepb.CreateTransactionPayload{
					Reference: account + ":recredit",
					Script: &commonpb.Script{Plain: fmt.Sprintf(`vars {
	account $dst = meta(@%s, "%s")
}
send [%s %d] (
	source = @world
	destination = $dst
)`, account, probeMetadataKey, probeAsset, probeSecondAmount)},
				},
			}},
		}},
	}))
	// meta() on an absent key fails the script with an execution error.
	hidden := err != nil && internal.HasErrorReason(err, domain.ErrReasonNumscriptExecutionError)
	assert.AlwaysOrUnreachable(!hidden, "account metadata written across a Bloom rebuild stays visible to Numscript", details.With(internal.Details{
		"error": fmt.Sprint(err),
	}))
	if err != nil {
		if !hidden && !internal.IsTolerated(err) && !internal.IsAmbiguousCommit(err) {
			log.Printf("config-change: bloom probe re-credit of %s failed: %s", account, err)
		}

		return
	}

	acct, err := client.GetAccount(ctx, &servicepb.GetAccountRequest{Ledger: p.ledger, Address: account})
	if err != nil {
		internal.LogCleanupError("read bloom probe account", err)

		return
	}
	input := accountInput(acct, probeAsset)
	want := big.NewInt(probeFirstAmount + probeSecondAmount)
	assert.AlwaysOrUnreachable(input != nil && input.Cmp(want) == 0, "cumulative volume written across a Bloom rebuild survives a cold preload", details.With(internal.Details{
		"expectedInput": want.String(),
		"actualInput":   fmt.Sprint(input),
	}))
	got := acct.GetMetadata()[probeMetadataKey].GetStringValue()
	assert.AlwaysOrUnreachable(got == account, "account metadata written across a Bloom rebuild survives", details.With(internal.Details{
		"expected": account,
		"actual":   got,
	}))
	assert.Reachable("config-change bloom probe verified an account", details)
}

func accountInput(acct *commonpb.Account, asset string) *big.Int {
	for _, v := range acct.GetVolumes() {
		if v.GetAsset() != asset || v.GetColor() != "" {
			continue
		}
		input, err := v.GetVolumes().GetInput().ToBigInt()
		if err != nil {
			return nil
		}

		return input
	}

	return nil
}
