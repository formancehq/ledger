package oracle

import (
	"maps"
	"slices"
	"strconv"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// ClusterPolicy is the part of the replicated cluster policy that changes what
// Apply predicts. A committed policy replaces the applied one only when its
// revision is higher: a lower revision is stale and an equal one is the same
// policy, so a late commit of a superseded revision changes nothing.
type ClusterPolicy struct {
	Revision uint64
	// QueryCheckpointLimit caps live query checkpoints; zero means no cap.
	QueryCheckpointLimit uint64
	// Metadata bounds the metadata one command carries or produces. The zero
	// value models no ceilings, for fixtures that never configure a policy.
	Metadata MetadataLimits
}

// MetadataLimits are the per-command metadata ceilings: entries and bytes per
// entity, bytes per key and per value, and bytes across the whole command.
type MetadataLimits struct {
	MaxEntries      uint64
	MaxKeyBytes     uint64
	MaxValueBytes   uint64
	MaxEntityBytes  uint64
	MaxCommandBytes uint64
}

// PolicyOf reads the modeled fields of a committed cluster policy.
func PolicyOf(p *commonpb.ClusterPolicy) ClusterPolicy {
	return ClusterPolicy{
		Revision:             p.GetRevision(),
		QueryCheckpointLimit: p.GetQueryCheckpointLimit(),
		Metadata: MetadataLimits{
			MaxEntries:      p.GetMetadataMaxEntriesPerEntity(),
			MaxKeyBytes:     p.GetMetadataMaxKeyBytes(),
			MaxValueBytes:   p.GetMetadataMaxValueBytes(),
			MaxEntityBytes:  p.GetMetadataMaxEntityBytes(),
			MaxCommandBytes: p.GetMetadataMaxCommandBytes(),
		},
	}
}

// WithPolicy configures the committed cluster policy Apply runs under.
func (g GlobalState) WithPolicy(p ClusterPolicy) GlobalState {
	g.policy = p

	return g
}

// Policy returns the committed cluster policy.
func (g GlobalState) Policy() ClusterPolicy { return g.policy }

// applyPolicy commits a cluster policy proposal. It allocates no log and
// carries no business outcome, so it succeeds whatever the state.
func (g GlobalState) applyPolicy(p ClusterPolicy) ApplyResult {
	if p.Revision > g.policy.Revision {
		g.policy = p
	}

	return ApplyResult{OK: true, State: g}
}

func policyTerm(p ClusterPolicy) Digest {
	t := newTerm("cluster-policy")
	t.u64(p.Revision, p.QueryCheckpointLimit, p.Metadata.MaxEntries, p.Metadata.MaxKeyBytes,
		p.Metadata.MaxValueBytes, p.Metadata.MaxEntityBytes, p.Metadata.MaxCommandBytes)

	return t.sum()
}

func (l MetadataLimits) modeled() bool { return l != MetadataLimits{} }

// metadataValueBytes is a value's measured size: a string's bytes, a null's
// original text, eight bytes for the 64-bit scalars, one for a bool.
func metadataValueBytes(v *commonpb.MetadataValue) uint64 {
	switch t := v.GetType().(type) {
	case *commonpb.MetadataValue_StringValue:
		return uint64(len(t.StringValue))
	case *commonpb.MetadataValue_NullValue:
		return uint64(len(t.NullValue.GetOriginal()))
	case *commonpb.MetadataValue_IntValue, *commonpb.MetadataValue_UintValue, *commonpb.MetadataValue_DatetimeValue:
		return 8
	case *commonpb.MetadataValue_BoolValue:
		return 1
	default:
		return 0
	}
}

func metadataMapBytes(m map[string]*commonpb.MetadataValue) uint64 {
	var total uint64
	for key, value := range m {
		total += uint64(len(key)) + metadataValueBytes(value)
	}

	return total
}

func accountMetadataBytes(accounts map[string]*commonpb.MetadataMap) uint64 {
	var total uint64
	for _, mm := range accounts {
		total += metadataMapBytes(mm.GetValues())
	}

	return total
}

// requestMetadataBytes is the metadata a request carries: every map it sets
// and every bare key it deletes or retypes.
func requestMetadataBytes(req *servicepb.Request) uint64 {
	switch r := req.GetType().(type) {
	case *servicepb.Request_CreateLedger:
		return metadataMapBytes(r.CreateLedger.GetMetadata())
	case *servicepb.Request_SaveLedgerMetadata:
		return metadataMapBytes(r.SaveLedgerMetadata.GetMetadata())
	case *servicepb.Request_DeleteLedgerMetadata:
		return uint64(len(r.DeleteLedgerMetadata.GetKey()))
	case *servicepb.Request_SetMetadataFieldType:
		return uint64(len(r.SetMetadataFieldType.GetKey()))
	case *servicepb.Request_RemoveMetadataFieldType:
		return uint64(len(r.RemoveMetadataFieldType.GetKey()))
	case *servicepb.Request_Apply:
		switch a := r.Apply.GetAction().GetData().(type) {
		case *servicepb.LedgerAction_CreateTransaction, *servicepb.LedgerAction_ExecuteNumscript:
			ct := CreateOf(req)

			return metadataMapBytes(ct.GetMetadata()) + accountMetadataBytes(ct.GetAccountMetadata())
		case *servicepb.LedgerAction_RevertTransaction:
			return metadataMapBytes(a.RevertTransaction.GetMetadata())
		case *servicepb.LedgerAction_AddMetadata:
			return metadataMapBytes(a.AddMetadata.GetMetadata())
		case *servicepb.LedgerAction_DeleteMetadata:
			return uint64(len(a.DeleteMetadata.GetKey()))
		}
	}

	return 0
}

// commandBudget is the metadata measured across one bulk. It starts with
// what every request carries; a committed transaction then replaces its own
// input with the metadata it actually stores, Numscript output included.
type commandBudget struct {
	limits MetadataLimits
	bytes  uint64
}

func newCommandBudget(limits MetadataLimits, requests []*servicepb.Request) *commandBudget {
	b := &commandBudget{limits: limits}
	for _, req := range requests {
		b.bytes += requestMetadataBytes(req)
	}

	return b
}

func limitFacts(dimension string, limit, actual uint64) map[string]string {
	return map[string]string{
		"dimension": dimension,
		"limit":     strconv.FormatUint(limit, 10),
		"actual":    strconv.FormatUint(actual, 10),
	}
}

// entityRejection bounds one entity's map: its entry count, then its total,
// then each entry, reporting the smallest offending key so the outcome is a
// function of the map alone. A key is bounded before its value.
func (l MetadataLimits) entityRejection(m map[string]*commonpb.MetadataValue, account string) *rejection {
	code, keyCode := "METADATA_LIMIT_EXCEEDED", "METADATA_KEY_LIMIT_EXCEEDED"
	withAccount := func(facts map[string]string) map[string]string { return facts }
	if account != "" {
		code, keyCode = "ACCOUNT_METADATA_LIMIT_EXCEEDED", "ACCOUNT_METADATA_KEY_LIMIT_EXCEEDED"
		withAccount = func(facts map[string]string) map[string]string {
			facts["account"] = account

			return facts
		}
	}

	if n := uint64(len(m)); n > l.MaxEntries {
		return refuse(code, withAccount(limitFacts("entries", l.MaxEntries, n)))
	}
	if total := metadataMapBytes(m); total > l.MaxEntityBytes {
		return refuse(code, withAccount(limitFacts("entity", l.MaxEntityBytes, total)))
	}
	for _, key := range slices.Sorted(maps.Keys(m)) {
		facts := limitFacts("key", l.MaxKeyBytes, uint64(len(key)))
		if uint64(len(key)) <= l.MaxKeyBytes {
			size := metadataValueBytes(m[key])
			if size <= l.MaxValueBytes {
				continue
			}
			facts = limitFacts("value", l.MaxValueBytes, size)
		}
		facts["key"] = key

		return refuse(keyCode, withAccount(facts))
	}

	return nil
}

// accountsRejection bounds each account's map, reporting the smallest
// offending account.
func (l MetadataLimits) accountsRejection(accounts map[string]*commonpb.MetadataMap) *rejection {
	for _, account := range slices.Sorted(maps.Keys(accounts)) {
		if r := l.entityRejection(accounts[account].GetValues(), account); r != nil {
			return r
		}
	}

	return nil
}

func (l MetadataLimits) commandRejection(total uint64) *rejection {
	if total > l.MaxCommandBytes {
		return refuse("METADATA_LIMIT_EXCEEDED", limitFacts("command", l.MaxCommandBytes, total))
	}

	return nil
}

// mapRejection bounds a caller map a save, ledger creation or reversal
// stores. An empty map stores nothing and is not bounded.
func (b *commandBudget) mapRejection(m map[string]*commonpb.MetadataValue) *rejection {
	if !b.limits.modeled() || len(m) == 0 {
		return nil
	}
	if r := b.limits.entityRejection(m, ""); r != nil {
		return r
	}

	return b.limits.commandRejection(b.bytes)
}

// keyRejection bounds a bare key a deletion or schema change names.
func (b *commandBudget) keyRejection(key string) *rejection {
	if !b.limits.modeled() {
		return nil
	}
	if n := uint64(len(key)); n > b.limits.MaxKeyBytes {
		facts := limitFacts("key", b.limits.MaxKeyBytes, n)
		facts["key"] = key

		return refuse("METADATA_KEY_LIMIT_EXCEEDED", facts)
	}

	return b.limits.commandRejection(b.bytes)
}

// transactionRejection bounds what a transaction stores: its merged metadata
// (a metadata-only execution has none), each account's merged map, and the
// command once the transaction's input is replaced by that output. commit
// records the replacement; call it only once the transaction succeeds.
func (b *commandBudget) transactionRejection(ct *servicepb.CreateTransactionPayload, txMeta map[string]*commonpb.MetadataValue, accounts map[string]*commonpb.MetadataMap, metadataOnly bool) (commit func(), r *rejection) {
	commit = func() {}
	if !b.limits.modeled() {
		return commit, nil
	}
	if !metadataOnly {
		if r := b.limits.entityRejection(txMeta, ""); r != nil {
			return commit, r
		}
	}
	if r := b.limits.accountsRejection(accounts); r != nil {
		return commit, r
	}

	input := metadataMapBytes(ct.GetMetadata()) + accountMetadataBytes(ct.GetAccountMetadata())
	total := b.bytes + metadataMapBytes(txMeta) + accountMetadataBytes(accounts) - input
	if r := b.limits.commandRejection(total); r != nil {
		return commit, r
	}

	return func() { b.bytes = total }, nil
}
