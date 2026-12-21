package main

import (
	"cmp"
	"fmt"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
)

// accountDatesMatch reports whether an account's served dates fit its lifetime
// inc (openapi.yml Account): all three present exactly while the lifetime is
// open; insertionDate and updatedAt equal while a single bulk wrote it, and
// insertion strictly first once a later bulk did — every bulk is a proposal
// with a strictly later date. firstUsage follows client transaction
// timestamps, so it is unordered with the other two.
func accountDatesMatch(inc oracle.Incarnation, acct *commonpb.Account) bool {
	inserted, updated, firstUsage := acct.GetInsertionDate(), acct.GetUpdatedAt(), acct.GetFirstUsage()
	if !inc.Open {
		return inserted == nil && updated == nil && firstUsage == nil
	}
	if inserted == nil || updated == nil || firstUsage == nil {
		return false
	}
	if inc.Writes == 1 {
		return inserted.GetData() == updated.GetData()
	}

	return inserted.GetData() < updated.GetData()
}

// accountRef names one account of one ledger.
type accountRef struct{ ledger, addr string }

// lifetimeDates are the dates served for one account lifetime.
type lifetimeDates struct {
	inserted uint64
	// updated maps the lifetime's write count to the updatedAt served for it.
	updated map[uint64]uint64
}

func (d *lifetimeDates) latest() uint64 {
	var latest uint64
	for _, u := range d.updated {
		latest = max(latest, u)
	}

	return latest
}

// observeAccountDates compares a matched account's dates with every earlier
// observation of the same address, then records them. Dates are not
// predictable, but they are functions of the lifetime's identity: within an
// epoch, insertionDate never changes and updatedAt moves forward with each
// writing bulk; a later epoch starts after every date of an earlier one. The
// identity is only exact when the committed model state holds the lifetime
// the read saw, so a read racing a candidate bulk that may write the account
// is skipped.
func (c *Checker) observeAccountDates(maxTicket uint64, ledger string, acct *commonpb.Account) {
	c.mu.Lock()
	details, probes := c.observeAccountDatesLocked(maxTicket, ledger, acct)
	c.mu.Unlock()

	if details != nil {
		assert.Unreachable("singleton_driver_model: account dates inconsistent across reads", details)
	}
	for _, msg := range probes {
		emitCoverage(true, msg, internal.Details{"ledger": ledger})
	}
}

// observeAccountDatesLocked is observeAccountDates under c.mu, returning the
// finding's details, or nil, and the coverage probes the observation satisfies.
func (c *Checker) observeAccountDatesLocked(maxTicket uint64, ledger string, acct *commonpb.Account) (internal.Details, []string) {
	addr := acct.GetAddress()
	if !c.accountSettled(maxTicket, ledger, addr) {
		return nil, nil
	}
	ls, live := liveLedgerState(c.modelState, ledger)
	if !live {
		return nil, nil
	}

	inc := ls.Incarnation(addr)
	if !inc.Open || acct.GetInsertionDate() == nil || acct.GetUpdatedAt() == nil {
		return nil, nil
	}

	inserted, updated := acct.GetInsertionDate().GetData(), acct.GetUpdatedAt().GetData()
	ref := accountRef{ledger: ledger, addr: addr}
	finding := func(rule string, epoch uint64, seen *lifetimeDates) internal.Details {
		return internal.Details{
			"ledger":       ledger,
			"address":      addr,
			"rule":         rule,
			"epoch":        inc.Epoch,
			"writes":       inc.Writes,
			"insertedAt":   inserted,
			"updatedAt":    updated,
			"seenEpoch":    epoch,
			"seenInserted": seen.inserted,
			"seenUpdated":  fmt.Sprint(seen.updated),
		}
	}

	for epoch, seen := range c.accountDates[ref] {
		switch {
		case epoch < inc.Epoch:
			if seen.latest() >= inserted {
				return finding("a reopened lifetime starts after every date of an earlier one", epoch, seen), nil
			}
		case epoch > inc.Epoch:
			if seen.inserted <= updated {
				return finding("an earlier lifetime ends before a later one starts", epoch, seen), nil
			}
		default:
			if seen.inserted != inserted {
				return finding("insertionDate is fixed for a lifetime", epoch, seen), nil
			}
			for writes, u := range seen.updated {
				if cmp.Compare(writes, inc.Writes) != cmp.Compare(u, updated) {
					return finding("updatedAt moves forward with each writing bulk", epoch, seen), nil
				}
			}
		}
	}

	lifetimes := c.accountDates[ref]
	if lifetimes == nil {
		lifetimes = map[uint64]*lifetimeDates{}
		c.accountDates[ref] = lifetimes
	}
	seen := lifetimes[inc.Epoch]
	if seen == nil {
		seen = &lifetimeDates{inserted: inserted, updated: map[uint64]uint64{}}
		lifetimes[inc.Epoch] = seen
	}
	seen.updated[inc.Writes] = updated

	var probes []string
	if len(seen.updated) > 1 {
		probes = append(probes, coverageDatesMovedMessage)
	}
	if len(lifetimes) > 1 {
		probes = append(probes, coverageDatesReopenedMessage)
	}

	return nil, probes
}

// accountSettled reports whether no in-flight or undrained bulk that could
// precede a read with high-water maxTicket may write addr in ledger. A
// lifetime only changes when its account is written, so every candidate base
// then holds the committed model state's lifetime for addr. Caller holds c.mu.
func (c *Checker) accountSettled(maxTicket uint64, ledger, addr string) bool {
	for _, pe := range c.pending {
		if pe.obs.ticket <= maxTicket && bulkMayWriteAccount(pe.obs.bulk, ledger, addr) {
			return false
		}
	}
	for ticket, bulk := range c.inflight {
		if ticket <= maxTicket && bulkMayWriteAccount(bulk, ledger, addr) {
			return false
		}
	}

	return true
}

// bulkMayWriteAccount over-approximates whether bulk can write a volume or
// metadata of addr in ledger, or change whether the ledger is live. A script
// or a revert may write any account.
func bulkMayWriteAccount(bulk oracle.Bulk, ledger, addr string) bool {
	for _, req := range bulk.Requests {
		if oracle.LedgerOf(req) != ledger {
			continue
		}

		switch r := req.GetType().(type) {
		case *servicepb.Request_CreateLedger, *servicepb.Request_DeleteLedger, *servicepb.Request_PromoteLedger:
			return true
		case *servicepb.Request_Apply:
			if applyMayWriteAccount(r.Apply.GetAction(), addr) {
				return true
			}
		case *servicepb.Request_SetDefaultEnforcementMode, *servicepb.Request_AddAccountType, *servicepb.Request_RemoveAccountType,
			*servicepb.Request_SaveLedgerMetadata, *servicepb.Request_DeleteLedgerMetadata,
			*servicepb.Request_SetMetadataFieldType, *servicepb.Request_RemoveMetadataFieldType,
			*servicepb.Request_CreateIndex, *servicepb.Request_DropIndex,
			*servicepb.Request_CreatePreparedQuery, *servicepb.Request_UpdatePreparedQuery, *servicepb.Request_DeletePreparedQuery,
			*servicepb.Request_SaveNumscript:
		default:
			return true
		}
	}

	return false
}

func applyMayWriteAccount(action *servicepb.LedgerAction, addr string) bool {
	switch a := action.GetData().(type) {
	case *servicepb.LedgerAction_CreateTransaction:
		ct := a.CreateTransaction
		if oracle.IsScripted(ct) {
			return true
		}
		if _, ok := ct.GetAccountMetadata()[addr]; ok {
			return true
		}
		for _, p := range ct.GetPostings() {
			if p.GetSource() == addr || p.GetDestination() == addr {
				return true
			}
		}

		return false
	case *servicepb.LedgerAction_AddMetadata:
		return a.AddMetadata.GetTarget().GetAccount().GetAddr() == addr
	case *servicepb.LedgerAction_DeleteMetadata:
		return a.DeleteMetadata.GetTarget().GetAccount().GetAddr() == addr
	case *servicepb.LedgerAction_SetDefaultEnforcementMode:
		return false
	default:
		return true
	}
}

// renderAccountDates formats a served account's dates for a finding.
func renderAccountDates(acct *commonpb.Account) string {
	if acct == nil {
		return "not found"
	}

	return fmt.Sprintf("inserted=%v updated=%v firstUsage=%v",
		acct.GetInsertionDate().GetData(), acct.GetUpdatedAt().GetData(), acct.GetFirstUsage().GetData())
}

// modelIncarnationDump formats the committed model's lifetime for addr.
// Acquires c.mu.
func (c *Checker) modelIncarnationDump(ledger, addr string) string {
	c.mu.Lock()
	defer c.mu.Unlock()

	inc := c.modelState.Ledger(ledger).Incarnation(addr)

	return fmt.Sprintf("epoch=%d writes=%d open=%t persistence=%s", inc.Epoch, inc.Writes, inc.Open, inc.Persistence)
}
