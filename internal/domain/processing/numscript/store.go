package numscript

import (
	"context"
	"math/big"
	"sort"
	"strings"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// MaxForceBalance is returned for all accounts when force mode is enabled.
// This effectively allows any amount to be sent from any account, bypassing
// balance checks in Numscript execution.
var MaxForceBalance = new(big.Int).Exp(big.NewInt(2), big.NewInt(256), nil)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source=store.go -destination=valuesource_generated_test.go -typed -package=numscript ValueSource
//go:generate mockgen -write_source_comment=false -write_package_comment=false -source=store.go -destination=numscriptmock/valuesource_generated.go -typed -package=numscriptmock ValueSource

// ValueSource is the minimal read surface the Numscript dependency resolver and
// the force-free execution path need: a per-(account, asset, color) balance and
// a per-(account, key) metadata value. It abstracts over where the values come
// from so the same numscript.Store adapter serves both:
//
//   - admission time: values read from a Pebble snapshot;
//   - FSM apply time: values read through the coverage-gated Scope, which never
//     touches Pebble (invariant #3) and only admits keys admission declared in
//     the preload set (invariant #9).
//
// Balance returns the (Input - Output) balance for (account, asset, color); the
// color selects the segregated volume bucket (empty color is its own bucket). A
// fresh account with no volume must return a zero balance, not an error.
// Metadata returns the verbatim stored value and whether it was present.
type ValueSource interface {
	Balance(account, asset, color string) (*big.Int, error)
	Metadata(account, key string) (value string, present bool, err error)
}

// Store adapts a ValueSource to the numscript library's Store interface. The
// upstream dependency resolver calls GetBalances / GetAccountsMetadata with
// batched, slice-shaped queries; this translates each row through the
// ValueSource.
//
// Color IS modelled by Ledger volumes: the query's Color selects a segregated
// (account, asset, color) bucket and is threaded into the lookup, then echoed
// back on the returned row so the resolver's key matching lines up. Scope is
// NOT modelled (a distinct Numscript concept) — a scope-qualified query is
// rejected outright. Account metadata has no color dimension, only scope (also
// rejected).
//
// When force is set, GetBalances short-circuits to MaxForceBalance for every
// queried (account, asset, color), bypassing balance checks — this mirrors the
// transaction's force flag on the execution path.
type Store struct {
	source ValueSource
	force  bool
}

// NewStore builds a numscript Store over a ValueSource. force=true returns
// unlimited balances (force mode); force=false reads real balances.
func NewStore(source ValueSource, force bool) *Store {
	return &Store{source: source, force: force}
}

func (s *Store) GetBalances(_ context.Context, query numscriptlib.BalanceQuery) (numscriptlib.Balances, error) {
	out := make(numscriptlib.Balances, 0, len(query))
	for _, item := range query {
		// Color IS a volume dimension: the query's Color resolves its own
		// segregated (account, asset, color) bucket, threaded into the lookup
		// below. Scope is NOT modelled — a scope view of (account, asset) would
		// collapse onto the single volume and let one script spend the same funds
		// once per scope (EN-1406 P1-2), so reject a scope-qualified query outright.
		if item.Scope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}

		var balance *big.Int
		if s.force {
			balance = new(big.Int).Set(MaxForceBalance)
		} else {
			b, err := s.source.Balance(item.Account, item.Asset, item.Color)
			if err != nil {
				return nil, err
			}

			if b == nil {
				b = new(big.Int)
			}

			balance = b
		}

		out = append(out, numscriptlib.BalanceRow{
			Account: item.Account,
			Asset:   item.Asset,
			Color:   item.Color,
			Scope:   item.Scope,
			Amount:  balance,
		})
	}

	return out, nil
}

func (s *Store) GetAccountsMetadata(_ context.Context, query numscriptlib.MetadataQuery) (numscriptlib.AccountsMetadata, error) {
	var out numscriptlib.AccountsMetadata
	for _, item := range query {
		// Ledger account metadata is keyed by (ledger, account, key) with no scope
		// dimension (and no color dimension), so a scope-qualified metadata read
		// would collapse to the same entry as the unscoped one — reject it, the
		// same reason scope-qualified balances are rejected (EN-1406 P1-2).
		if item.Scope != "" {
			return nil, domain.ErrScopedBalanceUnsupported
		}

		for _, key := range item.Keys {
			value, present, err := s.source.Metadata(item.Account, key)
			if err != nil {
				return nil, err
			}

			if !present {
				continue
			}

			out = append(out, numscriptlib.AccountMetadataRow{
				Account: item.Account,
				Scope:   item.Scope,
				Key:     key,
				Value:   value,
			})
		}
	}

	return out, nil
}

// RecordingStore wraps a numscript.Store and records every value the resolver
// reads through it, keyed by query, so the exact inputs that determined the
// resolved dependency set can be bound to the order via Hash().
//
// The FSM re-resolves against preloaded values, wraps its own RecordingStore,
// and compares hashes: a mismatch means an input value changed between
// admission and apply, so the preload set may be wrong (see
// domain.ErrStaleInputsResolution / EN-1406).
type RecordingStore struct {
	inner numscriptlib.Store

	balanceRecords  map[string]string // "account\x00asset\x00color\x00scope" -> amount (decimal)
	metadataRecords map[string]string // "account\x00scope\x00key" -> value or absent sentinel

	force         bool // mirrors the inner Store's force flag; forced balance reads consult no state
	readAttempted bool // set before any inner lookup that reads real mutable state
}

// NewRecordingStore wraps inner so that every balance/metadata it returns is
// recorded for later hashing. force must mirror the inner Store's force flag so
// GetBalances knows a forced lookup consults no state (see readAttempted gating).
func NewRecordingStore(inner numscriptlib.Store, force bool) *RecordingStore {
	return &RecordingStore{
		inner:           inner,
		force:           force,
		balanceRecords:  map[string]string{},
		metadataRecords: map[string]string{},
	}
}

func (s *RecordingStore) GetBalances(ctx context.Context, query numscriptlib.BalanceQuery) (numscriptlib.Balances, error) {
	// Under force the inner Store short-circuits to MaxForceBalance without
	// consulting the ValueSource (see Store.GetBalances), so a forced balance
	// query reads no mutable state. Marking a read attempt here would make
	// classifyResolutionFailure treat a later deterministic failure as
	// state-dependent and forward it under an idempotency key into an indefinite
	// PRELOAD_UNAVAILABLE loop — the exact failure mode EN-1557 stops. Metadata
	// reads still consult real state even under force, so GetAccountsMetadata
	// keeps marking unconditionally.
	if !s.force {
		s.readAttempted = true
	}

	rows, err := s.inner.GetBalances(ctx, query)
	if err != nil {
		return nil, err
	}

	for _, row := range rows {
		amount := "0"
		if row.Amount != nil {
			amount = row.Amount.String()
		}

		s.balanceRecords[balanceRecordKey(row.Account, row.Asset, row.Color, row.Scope)] = amount
	}

	return rows, nil
}

// metadataAbsentSentinel marks a metadata key the resolver asked for but the
// store had no value for. Absence is part of the resolution input: a key that
// gains a value between admission and apply must invalidate the resolution, so
// an admission-time "absent" must hash differently from an apply-time value.
// The leading NUL cannot collide with a real stored value (metadata values are
// validated NUL-free before storage).
const metadataAbsentSentinel = "\x00absent"

func (s *RecordingStore) GetAccountsMetadata(ctx context.Context, query numscriptlib.MetadataQuery) (numscriptlib.AccountsMetadata, error) {
	s.readAttempted = true

	rows, err := s.inner.GetAccountsMetadata(ctx, query)
	if err != nil {
		return nil, err
	}

	present := make(map[string]string, len(rows))
	for _, row := range rows {
		present[metadataRecordKey(row.Account, row.Scope, row.Key)] = row.Value
	}

	for _, item := range query {
		for _, key := range item.Keys {
			k := metadataRecordKey(item.Account, item.Scope, key)
			if value, ok := present[k]; ok {
				s.metadataRecords[k] = value
			} else {
				s.metadataRecords[k] = metadataAbsentSentinel
			}
		}
	}

	return rows, nil
}

func balanceRecordKey(account, asset, color, scope string) string {
	return account + "\x00" + asset + "\x00" + color + "\x00" + scope
}

func metadataRecordKey(account, scope, key string) string {
	return account + "\x00" + scope + "\x00" + key
}

// ReadNothing reports whether the resolution consulted no balance or metadata
// input at all. Such orders carry no stale-inputs hash, so the FSM skips the
// comparison entirely.
func (s *RecordingStore) ReadNothing() bool {
	return len(s.balanceRecords) == 0 && len(s.metadataRecords) == 0
}

// MutableReadAttempted reports whether the resolver delegated a lookup that
// reads real mutable state, INCLUDING a lookup that returned an error and
// therefore recorded no value. A forced balance query is NOT such a lookup: it
// short-circuits to MaxForceBalance without consulting the ValueSource, so it
// never sets the flag (metadata reads consult real state even under force and
// still do). Distinct from ReadNothing(), which reflects only successfully
// recorded values and so cannot see a failed lookup. Admission uses this to tell
// a state-dependent resolution failure (a mutable read was attempted) from a
// deterministic one (no read) — see EN-1557.
func (s *RecordingStore) MutableReadAttempted() bool { return s.readAttempted }

// Hash returns a deterministic BLAKE3 digest over the recorded balance and
// metadata reads. Records are sorted so the digest is independent of the order
// the resolver happened to query in. When nothing was read (ReadNothing), Hash
// returns nil: there are no inputs to bind, and the FSM treats a nil/empty
// stored hash as "no stale check needed".
func (s *RecordingStore) Hash() []byte {
	if s.ReadNothing() {
		return nil
	}

	h := domain.NewObservationHasher()

	writeSection := func(label string, records map[string]string) {
		h.WriteStringField(label)
		keys := make([]string, 0, len(records))
		for k := range records {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		h.WriteCount(len(keys))
		for _, k := range keys {
			h.WriteStringField(k)
			h.WriteStringField(records[k])
		}
	}

	writeSection("balances", s.balanceRecords)
	writeSection("metadata", s.metadataRecords)

	return h.Sum()
}

// Observations returns one deterministic binding per resolved input. Each key
// was read during resolution and is therefore part of this order's coverage.
func (s *RecordingStore) Observations() []*raftcmdpb.InputObservation {
	observations := make([]*raftcmdpb.InputObservation, 0, len(s.balanceRecords)+len(s.metadataRecords))
	for key, value := range s.balanceRecords {
		parts := strings.Split(key, "\x00")
		observation := &raftcmdpb.InputObservation{Account: parts[0], Asset: parts[1], Color: parts[2]}
		observation.ValueHash = HashInputObservation(observation, value)
		observations = append(observations, observation)
	}
	for key, value := range s.metadataRecords {
		parts := strings.Split(key, "\x00")
		observation := &raftcmdpb.InputObservation{Metadata: true, Account: parts[0], Key: parts[2]}
		observation.ValueHash = HashInputObservation(observation, value)
		observations = append(observations, observation)
	}
	sort.Slice(observations, func(i, j int) bool {
		a, b := observations[i], observations[j]
		if a.GetMetadata() != b.GetMetadata() {
			return !a.GetMetadata()
		}
		if a.GetAccount() != b.GetAccount() {
			return a.GetAccount() < b.GetAccount()
		}
		if a.GetAsset() != b.GetAsset() {
			return a.GetAsset() < b.GetAsset()
		}
		if a.GetColor() != b.GetColor() {
			return a.GetColor() < b.GetColor()
		}

		return a.GetKey() < b.GetKey()
	})

	return observations
}

// HashInputObservation binds the typed key as well as its observed value.
// The absent metadata sentinel is intentionally a different value from "".
func HashInputObservation(observation *raftcmdpb.InputObservation, value string) []byte {
	h := domain.NewObservationHasher()
	if observation.GetMetadata() {
		h.WriteStringField("metadata")
	} else {
		h.WriteStringField("balance")
	}
	h.WriteStringField(observation.GetAccount())
	h.WriteStringField(observation.GetAsset())
	h.WriteStringField(observation.GetColor())
	h.WriteStringField(observation.GetKey())
	h.WriteStringField(value)

	return h.Sum()
}

// ObservationAbsentMetadata is the value used to bind an absent metadata read.
func ObservationAbsentMetadata() string { return metadataAbsentSentinel }
