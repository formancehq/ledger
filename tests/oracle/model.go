package oracle

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/holiman/uint256"
	"github.com/robfig/cron/v3"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// TypeState is the model's view of one account type.
type TypeState struct {
	Name         string
	Pattern      string
	Persistence  commonpb.AccountTypePersistence
	SegmentTypes map[string]*commonpb.SegmentType
}

func typeStateOf(name string, at *commonpb.AccountType) TypeState {
	var segmentTypes map[string]*commonpb.SegmentType
	for variable, st := range at.GetSegmentTypes() {
		if segmentTypes == nil {
			segmentTypes = map[string]*commonpb.SegmentType{}
		}
		segmentTypes[variable] = st.CloneVT()
	}

	return TypeState{Name: name, Pattern: at.GetPattern(), Persistence: at.GetPersistence(), SegmentTypes: segmentTypes}
}

// Incarnation is the model's view of an account's lifetime, from which the
// served insertionDate and updatedAt derive. Dates are proposal timestamps the
// model cannot predict; Epoch and Writes identify them instead. Every bulk is
// one proposal with a strictly later date, so within an epoch insertionDate is
// the date of write 1 and updatedAt the date of write Writes.
type Incarnation struct {
	// Epoch counts the lifetimes opened for the address, from 1.
	Epoch uint64
	// Writes counts the committed bulks that wrote a volume or metadata of
	// the account in the current lifetime.
	Writes uint64
	// Open is false once an EPHEMERAL lifetime closed; the account then
	// serves no dates until a write opens epoch Epoch+1.
	Open bool
	// Persistence is the account's type persistence as of its last write.
	Persistence commonpb.AccountTypePersistence
}

// VolumeKey is one (address, asset, color) cell of the volume table. Color ""
// is the uncolored bucket, segregated from every colored one.
type VolumeKey struct {
	Address string
	Asset   string
	Color   string
}

// MetaKey is one (address, key) cell of the account-metadata table.
type MetaKey struct {
	Address string
	Key     string
}

// CompareMetaKey compares MetaKeys by address, then key.
func CompareMetaKey(a, b MetaKey) int {
	if c := strings.Compare(a.Address, b.Address); c != 0 {
		return c
	}

	return strings.Compare(a.Key, b.Key)
}

// VolumePair is the cumulative input/output for one (address, asset, color) cell.
type VolumePair struct {
	Input  uint256.Int
	Output uint256.Int
}

// CompareVolumeKey compares VolumeKeys by address, then asset, then color —
// the order the write set stamps touched volumes in (write_set_new_volumes.go).
func CompareVolumeKey(a, b VolumeKey) int {
	if c := strings.Compare(a.Address, b.Address); c != 0 {
		return c
	}

	if c := strings.Compare(a.Asset, b.Asset); c != 0 {
		return c
	}

	return strings.Compare(a.Color, b.Color)
}

// LedgerState is one ledger's slice of the model: its chart of account types and
// per-cell volumes. Collection fields are persistent and fingerprinted (see
// pmap.go): mutations rebind values sharing structure with the old. The scalar
// enforcement mode is copied by value, so the checker forks state across
// hypothesized serializations by plain struct copy — forks never alias.
type LedgerState struct {
	defaultEnforcementMode commonpb.ChartEnforcementMode

	// ephemeralEvicted and transientUsed are the usage counters of the same
	// name: cells purged or created-and-zeroed per order plus the cells a closing
	// account still held, and the steady-state TRANSIENT cells per bulk.
	ephemeralEvicted uint64
	transientUsed    uint64
	types            Map[string, TypeState]
	volumes          Map[VolumeKey, VolumePair]
	metadata         Map[MetaKey, *commonpb.MetadataValue]
	ledgerMeta       Map[string, *commonpb.MetadataValue]
	// Declared metadata field types per key, driving value coercion. Keyed by
	// metadata key (the schema is per (target, key), not per address).
	accountFieldTypes Map[string, commonpb.MetadataType]
	ledgerFieldTypes  Map[string, commonpb.MetadataType]

	// txs is the transaction log: index i holds the transaction with id i+1, so
	// ids are dense and sequential, mirroring the server (first id is 1). Every
	// committed create is appended — referenced and unreferenced alike (drains,
	// transients, and reverts). The next id is txs.Len()+1. Records are replaced,
	// never mutated in place, so forks share the pointers and the fingerprint
	// terms stay valid.
	txs List[*txRecord]
	// txByRef indexes referenced transactions by reference -> id, for the
	// generator (which targets by reference) and reference-keyed metadata writes.
	txByRef               Map[string, int]
	transactionFieldTypes Map[string, commonpb.MetadataType]

	// indexes tracks the read-store indexes the ledger has, keyed by canonical
	// IndexID string. The value is the readiness flag: false = ambiguous (created,
	// backfill may still be BUILDING on some replica — a not-ready error is
	// tolerated), true = active (confirmed READY on all replicas — results are
	// required). CreateIndex adds an ambiguous entry; the driver's readiness
	// poller flips it to active; DropIndex removes it (instantaneous: a
	// linearizable read issued after the drop's response observes it gone).
	indexes Map[string, bool]
	// indexVersions is each index's forward_encoding_version: 1 at creation,
	// bumped by every declaration of its field's type.
	indexVersions Map[string, uint32]

	// preparedQueries is the ledger's prepared-query registry, keyed by name.
	// The value is the stored definition (name, target, filter) — the exact
	// shape ListPreparedQueries returns and ExecutePreparedQuery compiles. The
	// registry is part of the state's identity: two bases differing only in a
	// query's stored filter predict different execution windows.
	preparedQueries Map[string, *commonpb.PreparedQuery]

	// numscripts is the ledger's numscript library: immutable content per
	// (name, version). "latest" is derived (NumscriptLatest), never stored.
	numscripts Map[NumscriptKey, string]
	// numscriptDescriptions holds the description saved with each version.
	numscriptDescriptions Map[NumscriptKey, string]

	// logs is the ledger's log stream: index i holds the log with ledger-local
	// id i+1, dense from 1, mirroring the server's LedgerBoundaries.NextLogId
	// (initialised to 1 at CreateLedger, so the first apply lands on 1). Every
	// committed ledger-scoped order appends exactly one entry; a rejected one
	// appends none. An opted-in skipped order consumes one log id without
	// committing the failed order's mutations.
	logs List[*logRecord]

	// retypeWindows holds, per canonical metadata-index ID, the SET of declared
	// types the index's served version may still be bound to while retype
	// rewrites converge (EN-1724), encoded as a bitmask over MetadataType. The
	// schema flips at commit — fieldTypes above hold the new type — but each
	// replica serves its current version's bound type until that rewrite's
	// atomic switch, and a CHAIN of retypes advances the replica through every
	// intermediate binding: each switch briefly serves the superseded target
	// before the next rewrite lands. A query during the window is therefore
	// legal under any accumulated type, each as a whole window. A
	// SetMetadataFieldType on an indexed key adds the type it supersedes;
	// closed by the driver once every replica provably switched with no
	// rewrite pending; dies with the index on removal.
	retypeWindows Map[string, uint32]

	// incarnations holds every address that ever had a lifetime, closed ones
	// included so a reopen takes the next epoch.
	incarnations Map[string, Incarnation]
	// bulkMetaWritten collects the addresses whose metadata the current bulk
	// wrote; settleIncarnations consumes and empties it after each order. Empty
	// between bulks, so it is no part of the state's identity.
	bulkMetaWritten Map[string, bool]

	// compiledChart memoizes compiled() for the current types value — nil means
	// not yet compiled (an empty chart compiles to a non-nil empty slice). Every
	// types rebind must reset it to nil. Derived state: never mutated in place
	// (only replaced), so forks may share it, and it is no part of the state's
	// identity (collections/Fingerprint exclude it).
	compiledChart []accounttype.CompiledType
}

func NewLedgerState() LedgerState {
	return LedgerState{
		types:             NewMap[string, TypeState](stringComparer{}, typeTerm),
		volumes:           NewMap[VolumeKey, VolumePair](volumeKeyComparer{}, volumeTerm),
		metadata:          NewMap[MetaKey, *commonpb.MetadataValue](metaKeyComparer{}, accountMetaTerm),
		ledgerMeta:        NewMap[string, *commonpb.MetadataValue](stringComparer{}, ledgerMetaTerm),
		accountFieldTypes: NewMap[string, commonpb.MetadataType](stringComparer{}, fieldTypeTerm("AF")),
		ledgerFieldTypes:  NewMap[string, commonpb.MetadataType](stringComparer{}, fieldTypeTerm("LF")),

		txs:                   NewList[*txRecord](txTerm),
		txByRef:               NewMap[string, int](stringComparer{}, txRefTerm),
		transactionFieldTypes: NewMap[string, commonpb.MetadataType](stringComparer{}, fieldTypeTerm("TF")),

		indexes:               NewMap[string, bool](stringComparer{}, indexTerm),
		indexVersions:         NewMap[string, uint32](stringComparer{}, indexVersionTerm),
		preparedQueries:       NewMap[string, *commonpb.PreparedQuery](stringComparer{}, preparedQueryTerm),
		numscripts:            NewMap[NumscriptKey, string](numscriptKeyComparer{}, numscriptTerm),
		numscriptDescriptions: NewMap[NumscriptKey, string](numscriptKeyComparer{}, numscriptDescriptionTerm),
		retypeWindows:         NewMap[string, uint32](stringComparer{}, retypeWindowTerm),
		logs:                  NewList[*logRecord](logTerm),
		incarnations:          NewMap[string, Incarnation](stringComparer{}, incarnationTerm),
		bulkMetaWritten:       NewMap[string, bool](stringComparer{}, bulkWrittenTerm),
	}
}

// DefaultEnforcementMode returns the current ledger chart enforcement mode.
func (s LedgerState) DefaultEnforcementMode() commonpb.ChartEnforcementMode {
	return s.defaultEnforcementMode
}

// collections lists every fingerprinted collection a LedgerState carries —
// the single source Fingerprint and IsEmpty derive from, so neither can fall
// behind the struct's fields. txByRef is excluded: it is an index derived from
// txs, whose fingerprint already covers the (reference, id) pairs.
func (s *LedgerState) collections() []interface {
	Fingerprint() Digest
	Len() int
} {
	return []interface {
		Fingerprint() Digest
		Len() int
	}{
		s.types, s.volumes, s.metadata, s.ledgerMeta,
		s.accountFieldTypes, s.ledgerFieldTypes, s.transactionFieldTypes,
		s.txs, s.indexes, s.preparedQueries, s.numscripts, s.logs, s.retypeWindows,
		s.incarnations, s.numscriptDescriptions, s.indexVersions,
	}
}

// Fingerprint is the ledger state's 128-bit identity: a hash over its
// enforcement mode and collections' fingerprints in fixed field order.
func (s LedgerState) Fingerprint() Digest {
	t := newTerm("ledger-state")
	t.u64(uint64(s.defaultEnforcementMode), s.ephemeralEvicted, s.transientUsed)
	for _, c := range s.collections() {
		t.digest(c.Fingerprint())
	}

	return t.sum()
}

// IsEmpty reports whether the state holds nothing — the identity of a
// fresh NewLedgerState.
func (s LedgerState) IsEmpty() bool {
	if s.defaultEnforcementMode != commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT ||
		s.ephemeralEvicted != 0 || s.transientUsed != 0 {
		return false
	}
	for _, c := range s.collections() {
		if c.Len() > 0 {
			return false
		}
	}

	return true
}

// compiled compiles the current chart into the server's matcher form, memoized
// until the next chart op (which resets compiledChart — a chart op earlier in
// the same bulk must recompile).
func (s *LedgerState) compiled() []accounttype.CompiledType {
	if s.compiledChart == nil {
		pb := make(map[string]*commonpb.AccountType, s.types.Len())
		for name, t := range s.types.All() {
			pb[name] = &commonpb.AccountType{Name: t.Name, Pattern: t.Pattern}
		}

		s.compiledChart = accounttype.CompileTypes(pb)
		s.constrainChart(s.compiledChart)
	}

	return s.compiledChart
}

// match resolves addr to the type the server would pick (highest specificity,
// etc. — delegated to accounttype), or nil. compiled is passed in so a caller
// validating several addresses compiles the chart once.
func (s *LedgerState) match(addr string, compiled []accounttype.CompiledType) *TypeState {
	best := accounttype.FindMatchingType(addr, compiled)
	if best == nil {
		return nil
	}

	t, _ := s.types.Get(best.GetName())

	return &t
}

// Per-entry fingerprint terms. These are the model's canonical entry
// identities: two collections hold the same state exactly when their entries'
// terms form the same multiset (see pmap.go). Each starts with a distinct
// domain tag so entries of different collections can never collide.

func typeTerm(name string, ts TypeState) Digest {
	t := newTerm("T")
	t.str(name, ts.Name, ts.Pattern, RenderSegmentTypes(ts.SegmentTypes))
	t.u64(uint64(ts.Persistence))

	return t.sum()
}

func volumeTerm(k VolumeKey, v VolumePair) Digest {
	t := newTerm("V")
	t.str(k.Address, k.Asset, k.Color)
	t.u256(&v.Input)
	t.u256(&v.Output)

	return t.sum()
}

func accountMetaTerm(k MetaKey, v *commonpb.MetadataValue) Digest {
	t := newTerm("M")
	t.str(k.Address, k.Key, MetaValueString(v))

	return t.sum()
}

func incarnationTerm(addr string, inc Incarnation) Digest {
	t := newTerm("IN")
	t.str(addr)
	t.u64(inc.Epoch, inc.Writes, uint64(inc.Persistence))
	t.boolean(inc.Open)

	return t.sum()
}

func bulkWrittenTerm(addr string, _ bool) Digest {
	t := newTerm("BW")
	t.str(addr)

	return t.sum()
}

func ledgerMetaTerm(k string, v *commonpb.MetadataValue) Digest {
	t := newTerm("LM")
	t.str(k, MetaValueString(v))

	return t.sum()
}

// fieldTypeTerm builds the term function for one field-type table; the tag
// keeps the account/ledger/transaction tables in disjoint term spaces.
func fieldTypeTerm(tag string) func(string, commonpb.MetadataType) Digest {
	return func(k string, mt commonpb.MetadataType) Digest {
		t := newTerm(tag)
		t.str(k)
		t.u64(uint64(mt))

		return t.sum()
	}
}

// indexTerm fingerprints one index-registry entry. Readiness is part of the
// identity: two bases differing only in whether an index exists or is active
// predict different query outcomes, so they must not dedup.
func indexVersionTerm(canonical string, version uint32) Digest {
	t := newTerm("IV")
	t.str(canonical)
	t.u64(uint64(version))

	return t.sum()
}

func indexTerm(canonical string, active bool) Digest {
	t := newTerm("IX")
	t.str(canonical)
	t.boolean(active)

	return t.sum()
}

// preparedQueryTerm fingerprints one prepared-query registry entry over the
// stored definition's deterministic encoding, so a filter rewrite (the only
// thing an update changes) yields a different term. Two bases differing only
// in a stored filter predict different execution windows and must not dedup.
func preparedQueryTerm(name string, pq *commonpb.PreparedQuery) Digest {
	t := newTerm("PQ")
	t.str(name, string(pq.MarshalDeterministicVT(nil)))

	return t.sum()
}

// retypeWindowTerm fingerprints one open retype window. Part of the identity:
// bases differing only in whether a window is open — or in which types it has
// accumulated — accept different query outcomes, so they must not dedup.
func retypeWindowTerm(canonical string, typeMask uint32) Digest {
	t := newTerm("RW")
	t.str(canonical)
	t.u64(uint64(typeMask))

	return t.sum()
}

func txRefTerm(ref string, id int) Digest {
	t := newTerm("R")
	t.str(ref)
	t.u64(uint64(id))

	return t.sum()
}

// txTerm fingerprints one log entry: the tx's identity (id, reference,
// reverted, timestamp, revert relationships), postings, and metadata.
// Postings and timestamp belong in the fingerprint because two commuting
// unreferenced transactions can reach identical volumes and metadata under
// opposite serializations while differing only in which id holds which
// postings, or (for at-effective-date reverts) in the inherited timestamp —
// distinctions validateTransactionRead checks by id. The revert
// relationships (revertedBy, revertsTransaction, revertedAt) distinguish
// serializations where the same id is reverted by, or reverts, a different
// transaction.
// logRecord is one entry of the ledger log stream. The id is DERIVED, never
// taken from the server: the stream is dense from 1, so the model can predict
// it, and predicting it is what lets a mis-assigned id be caught at all. The
// date and the global sequence are learned from the commit response
// (LearnLogDate, LearnLogSequence): both are server-assigned with no derivable
// value — the sequence spans every ledger and the technical entries between
// them — and a zero or nil one means not yet learned.
type logRecord struct {
	id      uint64
	kind    string
	payload string
	// purged, newKept and ephemeral are the volume annotations the FSM hangs
	// on this log: cells classified at this order boundary as drained-to-zero,
	// newly kept, or created-and-zeroed. Derived, never learned.
	purged    string
	newKept   string
	ephemeral string
	// purgedAccounts names the EPHEMERAL accounts whose lifetime closed in
	// this log's bulk; the FSM hangs them on the ledger's last log of the bulk.
	purgedAccounts string
	date           *commonpb.Timestamp
	sequence       uint64
	// txID links a created_transaction / reverted_transaction log to the
	// transaction it announces, so the transaction embedded in the served log
	// can be held to the same record ListTransactions is held to. Zero for
	// every other kind.
	txID uint64
	// template and timestamp are a metadata-only execution's library name
	// (empty for an inline script) and client timestamp, which feed template
	// usage the way a transaction's do.
	template  string
	timestamp *commonpb.Timestamp
}

func logTerm(idx int, l *logRecord) Digest {
	t := newTerm("LOG")
	t.u64(uint64(idx), l.id, l.sequence, l.txID)
	t.str(l.kind, l.payload, l.purged, l.newKept, l.ephemeral, l.purgedAccounts, l.template)
	t.boolean(l.timestamp != nil)
	t.u64(l.timestamp.GetData())

	// A nil date (not yet learned) must not collide with any concrete value.
	t.boolean(l.date != nil)
	t.u64(l.date.GetData())

	return t.sum()
}

func txTerm(idx int, tx *txRecord) Digest {
	t := newTerm("TX")
	t.u64(uint64(idx), tx.id)
	t.str(tx.reference)
	t.boolean(tx.reverted)
	t.u64(tx.revertedBy, tx.revertsTransaction)
	t.boolean(tx.scripted)
	t.str(tx.template)

	// A nil timestamp (server-dated, unpredictable) must not collide with any
	// concrete value: validateTransactionRead skips the check only when nil.
	// Same for revertedAt.
	t.boolean(tx.timestamp != nil)
	t.u64(tx.timestamp.GetData())
	t.boolean(tx.insertedAt != nil)
	t.u64(tx.insertedAt.GetData())
	t.boolean(tx.revertedAt != nil)
	t.u64(tx.revertedAt.GetData())
	t.boolean(tx.changed)

	// The snapshot is frozen at the transaction's own sequence, so two states
	// agreeing on current balances can still disagree on it.
	for _, key := range sortedVolumeKeys(tx.pcv) {
		vp := tx.pcv[key]
		t.str(key.Address, key.Asset, key.Color)
		t.str(vp.Input.Dec(), vp.Output.Dec())
	}

	// indexedAddrs is derived at end of bulk, but two partial foldings can
	// stamp the same postings differently (exclusion depends on the chart and
	// balances at the stamping bulk's end), and the stamps drive address-query
	// predictions — so they are part of the record's identity.
	addrs := make([]string, 0, len(tx.indexedAddrs))
	for a := range tx.indexedAddrs {
		addrs = append(addrs, a)
	}
	sort.Strings(addrs)
	t.u64(uint64(len(addrs)))
	for _, a := range addrs {
		t.str(a)
		t.u64(uint64(tx.indexedAddrs[a]))
	}

	var amt uint256.Int
	t.u64(uint64(len(tx.postings)))
	for _, p := range tx.postings {
		p.GetAmount().IntoUint256(&amt)
		t.str(p.GetSource(), p.GetDestination(), p.GetAsset(), p.GetColor())
		t.u256(&amt)
	}

	keys := make([]string, 0, len(tx.metadata))
	for k := range tx.metadata {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	t.u64(uint64(len(keys)))
	for _, k := range keys {
		t.str(k, MetaValueString(tx.metadata[k]))
	}

	return t.sum()
}

// MetaValueString renders a metadata value as a canonical, type-tagged string,
// used for both hashing and equality: two values are equal iff their renderings
// match. The type tag keeps a string "5" distinct from an int 5.
func MetaValueString(v *commonpb.MetadataValue) string {
	switch t := v.GetType().(type) {
	case *commonpb.MetadataValue_StringValue:
		return "s:" + t.StringValue
	case *commonpb.MetadataValue_IntValue:
		return "i:" + strconv.FormatInt(t.IntValue, 10)
	case *commonpb.MetadataValue_UintValue:
		return "u:" + strconv.FormatUint(t.UintValue, 10)
	case *commonpb.MetadataValue_BoolValue:
		return "b:" + strconv.FormatBool(t.BoolValue)
	case *commonpb.MetadataValue_NullValue:
		return "n:" + t.NullValue.GetOriginal()
	case *commonpb.MetadataValue_DatetimeValue:
		return "d:" + strconv.FormatInt(t.DatetimeValue, 10)
	default:
		return "<nil>"
	}
}

// matchAddress resolves addr to its account type in this state (compiling the
// chart fresh), or nil. Convenience for callers that match a single address.
func (s *LedgerState) MatchAddress(addr string) *TypeState {
	return s.match(addr, s.compiled())
}

// vol returns the cell's volumes, or the zero pair (zero uint256s) if absent.
func (s *LedgerState) vol(key VolumeKey) VolumePair {
	v, _ := s.volumes.Get(key)

	return v
}

// accountMetadata returns addr's metadata as a key→value map (empty if none).
func (s *LedgerState) AccountMetadata(addr string) map[string]*commonpb.MetadataValue {
	out := map[string]*commonpb.MetadataValue{}
	for mk, v := range s.metadata.All() {
		if mk.Address == addr {
			out[mk.Key] = v
		}
	}

	return out
}

// GlobalState is the committed state across all ledgers — one LedgerState per
// ledger. It mirrors the single Raft log: bulks commit to the cluster in one
// global order, and each request in a bulk mutates its own ledger's sub-state.
//
// This is the pure forward model: given a state and a bulk, Apply predicts
// exactly what the server would do (per-request success/failure + the resulting
// state, atomically across whatever ledgers the bulk touches). It is deliberately
// separate from the checker's bookkeeping (in-flight set, re-order buffer,
// observations) so it can be unit-tested and forked.
type GlobalState struct {
	ledgers            map[string]LedgerState
	checkpoints        Map[string, uint64]
	nextCheckpointID   uint64
	checkpointLimit    uint64
	checkpointSchedule string
	lifecycle          Map[string, LedgerLifecycle]
	maintenance        bool
	// idempotency freezes the committed outcome of every keyed bulk, so a later
	// bulk carrying the same key replays it (Apply). It spans ledgers because a
	// bulk's key covers the whole atomic batch, whatever ledgers it touched.
	// Entries are immutable once frozen (infinite TTL — the model never evicts),
	// so forks share the pointers.
	idempotency Map[string, *frozenOutcome]
	// logs is the global log stream the server keeps in its log zone, keyed by
	// the cluster-wide sequence: every ledger's logs in commit order. It outlives
	// the ledgers it indexes — a deleted ledger's rows stay readable by sequence
	// — so it is filled as sequences are learned (LearnLogSequence) and never
	// pruned by Apply.
	logs Map[uint64, *globalLog]
}

// globalLog is one entry of the global log stream: the ledger and ledger-local
// id that own it, the row as the ledger stream holds it, and the transaction it
// announces, frozen at the moment the sequence was learned (tx records are
// copy-on-write, so the pointer never sees later metadata or revert updates).
type globalLog struct {
	ledger string
	id     uint64
	rec    *logRecord
	tx     *txRecord
}

// globalLogTerm fingerprints an entry by identity only. The stream is filled
// by LearnLogSequence, never by Apply, so every base forked from one committed
// state shares it verbatim and the row's content is already in logTerm.
func globalLogTerm(seq uint64, l *globalLog) Digest {
	t := newTerm("GLOG")
	t.u64(seq, l.id)
	t.str(l.ledger)

	return t.sum()
}

// frozenOutcome is a keyed bulk's recorded outcome: the exact requests it
// committed (to tell a genuine replay from a same-key/different-body conflict)
// and the per-order results the server will echo on every replay.
type frozenOutcome struct {
	requests []*servicepb.Request
	orders   []OrderResult
}

// frozenOutcomeTerm fingerprints one frozen entry. Frozen idempotency outcomes
// are observable through a replay, so bases that differ only in which id a key
// froze must stay distinct — otherwise candidateBases collapses two commuting
// keyed transactions (identical business state, opposite id assignments) and a
// replay can no longer resolve to the id the server actually returned. Only the
// outcome identity a replay reveals (per-order id) needs fingerprinting, not
// the whole result.
func frozenOutcomeTerm(key string, outcome *frozenOutcome) Digest {
	t := newTerm("IK")
	t.str(key)
	t.u64(uint64(len(outcome.orders)))
	for i, o := range outcome.orders {
		revertedID := uint64(0)
		if o.Revert != nil {
			revertedID = o.Revert.revertedID
		}
		t.u64(uint64(i), o.TxID, revertedID, o.CheckpointID)
	}

	return t.sum()
}

func NewGlobalState() GlobalState {
	return GlobalState{
		ledgers:          map[string]LedgerState{},
		checkpoints:      NewMap[string, uint64](stringComparer{}, checkpointTerm),
		nextCheckpointID: 1,
		lifecycle:        NewMap[string, LedgerLifecycle](stringComparer{}, lifecycleTerm),
		idempotency:      NewMap[string, *frozenOutcome](stringComparer{}, frozenOutcomeTerm),
		logs:             NewMap[uint64, *globalLog](uint64Comparer{}, globalLogTerm),
	}
}

// clone returns a copy with its own ledgers table. A LedgerState is a value of
// persistent collections, so the shallow copy is a full logical fork — forks
// never share mutable state. The idempotency table is itself persistent and
// carries over by value.
func (g GlobalState) clone() GlobalState {
	m := make(map[string]LedgerState, len(g.ledgers))
	maps.Copy(m, g.ledgers)

	g.ledgers = m

	return g
}

// ledger returns the named ledger's state, or an empty one if untouched.
func (g GlobalState) Ledger(name string) LedgerState {
	if ls, ok := g.ledgers[name]; ok {
		return ls
	}

	return NewLedgerState()
}

// Fingerprint is the state's 128-bit identity across all non-empty ledgers:
// the multiset sum of one term per ledger, so ledger order is irrelevant.
// candidateBases dedups on it, collapsing bases reached via different
// (commutative) serializations. Empty ledgers are skipped: Apply materializes
// a ledger entry for any ledger a bulk touches, even when the operation stores
// nothing (e.g. removing an undeclared field), and a present-but-stateless
// entry must not change the identity — otherwise candidateBases treats
// semantically-equal bases as distinct. Explicit lifecycle records still distinguish
// a created empty ledger from an absent name, including after deletion.
func (g GlobalState) Fingerprint() Digest {
	var d Digest
	for name, ls := range g.ledgers {
		if ls.IsEmpty() {
			continue
		}

		t := newTerm("L")
		t.str(name)
		t.digest(ls.Fingerprint())
		d = d.add(t.sum())
	}

	// The frozen idempotency table is part of the identity — see
	// frozenOutcomeTerm. Its terms are domain-tagged, so the plain sum keeps
	// them disjoint from the ledger terms. Lifecycle, maintenance, and checkpoint
	// state likewise remain observable independently of ledger data projections.
	t := newTerm("query-checkpoint-state")
	t.digest(g.checkpoints.Fingerprint())
	t.u64(g.nextCheckpointID, g.checkpointLimit)
	t.str(g.checkpointSchedule)

	maintenance := newTerm("maintenance")
	maintenance.u64(0)
	if g.maintenance {
		maintenance.u64(1)
	}

	return d.add(g.idempotency.Fingerprint()).add(g.lifecycle.Fingerprint()).add(g.logs.Fingerprint()).add(t.sum()).add(maintenance.sum())
}

// OrderResult is the predicted outcome of one request in a bulk. PCV holds the
// touched cells' post-commit volumes for a committed transaction (the server
// returns these per-tx); it is nil for non-transaction orders. Meta holds the
// predicted metadata effect for a committed metadata write, checked against the
// server's response log; it is nil for non-metadata orders.
type OrderResult struct {
	OK     bool
	Reason string
	PCV    map[VolumeKey]VolumePair
	Meta   *metaEffect
	// TxID is the id the server assigns to a committed CreateTransaction or the
	// new revert transaction (0 for any other order), checked against the log.
	TxID uint64
	// CheckpointID is the predicted created or deleted query checkpoint ID.
	CheckpointID uint64
	// Revert is set for a committed RevertTransaction: the original id and the
	// predicted reversed postings, checked against the RevertedTransaction log.
	Revert *revertEffect
	// Skipped describes an opted-in business failure that committed a log but no mutations.
	Skipped *commonpb.OrderSkippedLog
	// LogID is the independently assigned ledger-local log ID, zero for non-ledger logs.
	LogID uint64
	// PreparedQueryLog is the exact top-level audit payload produced by a
	// committed prepared-query lifecycle order. These orders do not have a
	// ledger-local LogID, but their echoed definitions are still observable.
	PreparedQueryLog *commonpb.LogPayload
	// SavedNumscript is the library entry a committed SaveNumscript echoes on
	// its top-level log; CreatedAt is server-dated and left unset.
	SavedNumscript *commonpb.NumscriptInfo
	// Postings and AccountMetadata are a committed create's postings and merged
	// account metadata as the server logs them: the request's own for a postings
	// create, the script's product under the caller's for a scripted one.
	Postings        []*commonpb.Posting
	AccountMetadata map[string]*commonpb.MetadataMap
	// MetadataOnly marks an ExecuteNumscript that committed account metadata
	// alone: its log is account_metadata_updated and no transaction exists.
	MetadataOnly bool
}

// metaEffect is a metadata write's predicted effect, for asserting the server's
// response log: the as-written values it should have stored (saved). Stored
// values are verbatim — the declared type is applied only on read.
type metaEffect struct {
	saved map[string]*commonpb.MetadataValue
}

// txRecord is a committed transaction in the log: its server-assigned id, its
// reference ("" for drains, transients, and reverts), its postings, its metadata
// (set at creation and by later metadata writes), and whether it has been
// reverted (a second revert is rejected). Records are replaced, never mutated in
// place, so clones safely share the pointer.
type txRecord struct {
	id        uint64
	reference string
	postings  []*commonpb.Posting
	metadata  map[string]*commonpb.MetadataValue
	reverted  bool
	// timestamp is the user-supplied CreateTransaction timestamp, stored verbatim
	// and echoed on reads. nil when the client sent none — the server then stamps
	// its own command date, which the model cannot predict, so reads skip the
	// timestamp check for such records. The checker may later fill a nil via
	// LearnTxStamps with the value the commit response carried.
	timestamp *commonpb.Timestamp
	// insertedAt is always server-stamped (never client-supplied), so it starts
	// nil and is known only once the checker learns it from the commit response.
	insertedAt *commonpb.Timestamp
	// Revert relationships, mirroring the server's Transaction fields: on a
	// reverted original, revertedBy carries the compensating transaction's id
	// and revertedAt its timestamp (nil when the compensating transaction is
	// server-dated — unpredictable, so reads skip it, like timestamp); on a
	// revert transaction, revertsTransaction carries the original's id. Zero
	// values mean not reverted / not a revert.
	revertedBy         uint64
	revertedAt         *commonpb.Timestamp
	revertsTransaction uint64
	// changed marks a transaction changed after its creation: a metadata save
	// that adds a key or changes a value, a metadata delete, or being reverted. Only a changed
	// transaction may serve an updatedAt later than its insertedAt.
	changed bool
	// scripted marks a create that ran a script, inline or by reference, and
	// template names the library script a reference ran ("" otherwise): the
	// usage counters derive from them.
	scripted bool
	template string
	// pcv is the transaction's post-commit volumes: for every cell its own
	// postings touched, the running volume once they had all applied. An
	// immutable historical snapshot, so a read must echo it unchanged however
	// far the balances have since moved. Derived, never learned.
	pcv map[VolumeKey]VolumePair
	// indexedAddrs is the transaction's account→tx index membership: per
	// posting-side account, which role rows (AddrIndexedSource /
	// AddrIndexedDestination bits) the index builder writes for this
	// transaction. Stamped at end of bulk (recordIndexedAddrs) — a posting side
	// whose cell is steady-state TRANSIENT gets no row. Purged EPHEMERAL
	// and grandfathered TRANSIENT cells retain mappings. The any-role
	// index is the union of the two bits.
	indexedAddrs map[string]uint8
}

// Bits of txRecord.indexedAddrs / IndexedAddrs.
const (
	AddrIndexedSource      uint8 = 1 << 0
	AddrIndexedDestination uint8 = 1 << 1
)

// revertEffect is a committed revert's predicted effect: the original
// transaction id (echoed as reverted_transaction_id) and the reversed postings.
// The revert transaction's own metadata is verified through a read of its log
// entry, not here.
type revertEffect struct {
	revertedID uint64
	postings   []*commonpb.Posting
}

// ApplyResult is the predicted outcome of applying a whole bulk.
//   - OK: the bulk committed.
//   - Reason: the rejection reason (domain.ErrReason*) when !OK — either the
//     first failing order's reason or an end-of-bulk reason
//     (TRANSIENT_ACCOUNT_NON_ZERO) not attributable to a single order.
//   - State: the resulting state (equals the input state when !OK).
//   - Orders: per-request detail, index-aligned with bulk.Requests, truncated
//     at the first failing order.
type ApplyResult struct {
	OK     bool
	Reason string
	State  GlobalState
	Orders []OrderResult
}

// LedgerOf returns the request ledger, or empty for cluster-scoped orders.
func LedgerOf(req *servicepb.Request) string {
	switch r := req.GetType().(type) {
	case *servicepb.Request_SetDefaultEnforcementMode:
		return r.SetDefaultEnforcementMode.GetLedger()
	case *servicepb.Request_CreateLedger:
		return r.CreateLedger.GetName()
	case *servicepb.Request_DeleteLedger:
		return r.DeleteLedger.GetName()
	case *servicepb.Request_PromoteLedger:
		return r.PromoteLedger.GetLedger()
	case *servicepb.Request_SetMaintenanceMode,
		*servicepb.Request_CreateQueryCheckpoint, *servicepb.Request_DeleteQueryCheckpoint,
		*servicepb.Request_SetQueryCheckpointSchedule, *servicepb.Request_DeleteQueryCheckpointSchedule:
		return ""
	case *servicepb.Request_Apply:
		return r.Apply.GetLedger()
	case *servicepb.Request_AddAccountType:
		return r.AddAccountType.GetLedger()
	case *servicepb.Request_RemoveAccountType:
		return r.RemoveAccountType.GetLedger()
	case *servicepb.Request_SaveLedgerMetadata:
		return r.SaveLedgerMetadata.GetLedger()
	case *servicepb.Request_DeleteLedgerMetadata:
		return r.DeleteLedgerMetadata.GetLedger()
	case *servicepb.Request_SetMetadataFieldType:
		return r.SetMetadataFieldType.GetLedger()
	case *servicepb.Request_RemoveMetadataFieldType:
		return r.RemoveMetadataFieldType.GetLedger()
	case *servicepb.Request_CreateIndex:
		return r.CreateIndex.GetLedger()
	case *servicepb.Request_DropIndex:
		return r.DropIndex.GetLedger()
	case *servicepb.Request_CreatePreparedQuery:
		return r.CreatePreparedQuery.GetLedger()
	case *servicepb.Request_UpdatePreparedQuery:
		return r.UpdatePreparedQuery.GetLedger()
	case *servicepb.Request_DeletePreparedQuery:
		return r.DeletePreparedQuery.GetLedger()
	case *servicepb.Request_SaveNumscript:
		return r.SaveNumscript.GetLedger()
	default:
		panic(fmt.Sprintf("LedgerOf: unmodeled request type %T", req.GetType()))
	}
}

// Apply folds bulk's requests into g in order, predicting each one. The server
// applies a bulk atomically (one Raft entry): the first failing request — or an
// end-of-bulk transient violation on any touched ledger — rejects the whole bulk
// and leaves every ledger unchanged. A bulk may span ledgers; each request is
// routed to its own ledger's sub-state and the end-of-bulk checks run per ledger.
// SeedInitialSchema declares a ledger's metadata field types the way
// CreateLedger's initial_schema does: state only, no log.
//
// The distinction is load-bearing. Replaying the declarations as
// SetMetadataFieldType requests through Apply reaches the same schema state,
// but on the server those types are recorded at creation and never processed
// as apply orders — they consume no ledger-local log id and never appear in
// ListLogs. Seeding through Apply would therefore put one phantom log at the
// head of the stream per declared field and shift every real log's id by that
// many.
func (g GlobalState) SeedInitialSchema(reqs []*servicepb.Request) GlobalState {
	next := g.clone()

	for _, req := range reqs {
		name := LedgerOf(req)

		ls, ok := next.ledgers[name]
		if !ok {
			ls = NewLedgerState()
		}

		ls.applyOne(req, map[VolumeKey]bool{}, uint64(ls.txs.Len()))
		next.ledgers[name] = ls
	}

	return next
}

func (g GlobalState) Apply(bulk Bulk) ApplyResult {
	return g.ApplyAdmitted(bulk, g.Admit(bulk))
}

// ApplyAdmitted applies bulk under a verdict admission reached on g or on an
// earlier state of the same history: the FSM sees every commit the admitting
// node saw, plus whatever landed in between.
func (g GlobalState) ApplyAdmitted(bulk Bulk, admission Admission) ApplyResult {
	// The cluster-wide maintenance interceptor rejects non-toggle bulks before
	// request conversion and structural validation. This ordering matters for a
	// malformed request observed while maintenance is enabled: the service
	// reports MAINTENANCE_MODE, not the request's validation error.
	if g.maintenance && !allMaintenanceRequests(bulk.Requests) {
		return ApplyResult{OK: false, Reason: domain.ErrReasonMaintenanceMode, State: g}
	}

	// Admission validates every order's structure and converts the whole batch
	// before it reaches the FSM, so a single malformed order rejects the entire
	// bulk ahead of any per-order FSM outcome. Structural rejections include invalid skippable reasons and
	// an empty create (no postings, no script → VALIDATION);
	// model it here so a bulk mixing an empty create with an FSM-rejecting order
	// reports VALIDATION, matching validateOrderContent rather than the FSM reason
	// the sequential pass below would reach first.
	for _, req := range bulk.Requests {
		if !validSkippableReasons(req.GetApply()) {
			return ApplyResult{Reason: domain.ErrReasonValidation, State: g}
		}
		if ct := req.GetApply().GetAction().GetCreateTransaction(); ct.GetScriptReference() != nil && ct.GetScript().GetPlain() != "" {
			return ApplyResult{Reason: domain.ErrScriptAndReferenceConflict.Reason(), State: g}
		}
		if executeConflict(req) {
			return ApplyResult{Reason: domain.ErrScriptAndReferenceConflict.Reason(), State: g}
		}
	}
	for _, req := range bulk.Requests {
		if reason := createContentReason(req.GetApply().GetAction().GetCreateTransaction()); reason != "" {
			return ApplyResult{OK: false, Reason: reason, State: g}
		}
		if reason := executeContentReason(req); reason != "" {
			return ApplyResult{OK: false, Reason: reason, State: g}
		}
		if reason := preparedQueryAdmissionReason(req); reason != "" {
			return ApplyResult{OK: false, Reason: reason, State: g}
		}
		if reason := mirrorCreateReason(req); reason != "" {
			return ApplyResult{OK: false, Reason: reason, State: g}
		}
	}

	if admission.reason != "" {
		return ApplyResult{OK: false, Reason: admission.reason, State: g}
	}

	// Per-batch idempotency, checked after admission's structural and maintenance
	// gates and before any other FSM outcome — mirroring the server,
	// where the dedup runs in the apply path ahead of ProcessOrders. Only
	// successes are frozen (see the commit return below), so a hit is always a
	// committed outcome: same body replays it verbatim with no new state; a
	// different body under the same key is a conflict.
	if bulk.IdempotencyKey != "" {
		if outcome, ok := g.idempotency.Get(bulk.IdempotencyKey); ok {
			if !RequestsEqual(outcome.requests, bulk.Requests) {
				return ApplyResult{OK: false, Reason: domain.ErrReasonIdempotencyKeyConflict, State: g}
			}

			return ApplyResult{OK: true, State: g, Orders: outcome.orders}
		}
	}

	next := g.clone()
	orders := make([]OrderResult, 0, len(bulk.Requests))
	touched := map[string]map[VolumeKey]bool{}
	candidates := futureEphemeralCandidates(bulk.Requests)
	selected := map[string]map[string]bool{}
	type orderTouch struct {
		ledger      string
		logIdx      int
		cells       map[VolumeKey]bool
		annotations volumeAnnotations
	}
	var orderTouches []orderTouch
	cellLifetimes := map[string]map[VolumeKey]volumeLifetime{}
	retired := map[string]struct{}{}

	// Transaction count per ledger as it stood before this bulk, captured on
	// first touch. The server records the same horizon (processApply stores the
	// pre-batch NextTransactionId) so it can tell a revert target this batch
	// creates — which admission could not observe, and which it therefore could
	// not declare volume coverage for — from one that already existed.
	batchInitialTxCount := map[string]uint64{}
	writtenEpochs := map[string]map[string]uint64{}

	for i, req := range bulk.Requests {
		// A forwarded order was never prepared: reaching it fails the batch,
		// after any earlier order's rejection. One that can skip on its
		// transaction reference first goes through the ledger checks and the
		// reference check below.
		forwardedCreate := admission.forwarded[i] && skipsOnReference(req)
		if admission.forwarded[i] && !forwardedCreate {
			return ApplyResult{Reason: domain.ErrReasonPreloadUnavailable, State: g, Orders: append(orders, OrderResult{Reason: domain.ErrReasonPreloadUnavailable})}
		}

		if oc, handled := next.applyCheckpoint(req); handled {
			orders = append(orders, oc)
			if !oc.OK {
				return ApplyResult{OK: false, Reason: oc.Reason, State: g, Orders: orders}
			}

			continue
		}
		name := LedgerOf(req)
		if oc, handled := next.applyLifecycle(req); handled {
			orders = append(orders, oc)
			if !oc.OK {
				return ApplyResult{Reason: oc.Reason, State: g, Orders: orders}
			}
			if req.GetDeleteLedger() != nil {
				retired[name] = struct{}{}
			}

			continue
		}
		if lc, exists := next.lifecycle.Get(name); exists && lc.Deleted {
			reason := domain.ErrReasonLedgerDeleted
			if save := req.GetSaveNumscript(); save != nil && savePayloadReason(save) != "" {
				// A save validates its payload before it loads the ledger.
				reason = savePayloadReason(save)
			}

			return ApplyResult{Reason: reason, State: g, Orders: append(orders, OrderResult{Reason: reason})}
		}

		if lc, exists := next.lifecycle.Get(name); exists && lc.Mode == commonpb.LedgerMode_LEDGER_MODE_MIRROR && mirrorRefuses(req) {
			return ApplyResult{Reason: domain.ErrReasonLedgerInMirrorMode, State: g, Orders: append(orders, OrderResult{Reason: domain.ErrReasonLedgerInMirrorMode})}
		}
		ls, ok := next.ledgers[name]
		if !ok {
			ls = NewLedgerState()
			next.ledgers[name] = ls
		}

		cells := touched[name]
		if cells == nil {
			cells = map[VolumeKey]bool{}
			touched[name] = cells
		}

		if _, seen := batchInitialTxCount[name]; !seen {
			batchInitialTxCount[name] = uint64(ls.txs.Len())
		}

		if cellLifetimes[name] == nil {
			cellLifetimes[name] = map[VolumeKey]volumeLifetime{}
		}
		orderCells := map[VolumeKey]bool{}

		beforeOrder := ls

		var oc OrderResult
		ct := CreateOf(req)
		referenceFree := !ls.txByRef.Has(ct.GetReference())
		if plan, replanned := admission.replanned[i]; replanned && referenceFree {
			// Admission forwarded this order's planning failure. Its reference
			// is free, so the FSM re-plans the script in place of running it.
			oc = OrderResult{Reason: ls.replan(ct, plan)}
		} else if forwardedCreate && referenceFree {
			return ApplyResult{Reason: domain.ErrReasonPreloadUnavailable, State: g, Orders: append(orders, OrderResult{Reason: domain.ErrReasonPreloadUnavailable})}
		} else if _, _, _, missing, _ := ls.scriptOf(ct, nil); admission.absent[i] && referenceFree && missing == "" {
			// The reference admission found missing was saved since: the FSM
			// rejects the order as stale and never runs the unplanned script.
			stale := domain.ErrStaleInputsResolution.Reason()

			return ApplyResult{Reason: stale, State: g, Orders: append(orders, OrderResult{Reason: stale})}
		} else if version := admission.latestVersions[i]; version != "" && referenceFree && ls.NumscriptLatest(ct.GetScriptReference().GetName()) != version {
			stale := domain.ErrStaleInputsResolution.Reason()

			return ApplyResult{Reason: stale, State: g, Orders: append(orders, OrderResult{Reason: stale})}
		} else {
			// A forwarded create whose reference is taken fails on it here,
			// before its script, and is skipped below.
			oc = ls.applyOne(req, orderCells, batchInitialTxCount[name])
		}
		if !oc.OK && slices.Contains(req.GetApply().GetSkippableReasons(), domain.ReasonCode(oc.Reason)) {
			ls = beforeOrder
			orderCells = map[VolumeKey]bool{}
			oc = OrderResult{OK: true, Skipped: predictSkippedLog(ls, req, oc.Reason)}
		}

		for key := range orderCells {
			cells[key] = true
		}

		accounts := map[string]struct{}{}
		if oc.OK && oc.Skipped == nil {
			for key := range orderCells {
				accounts[key.Address] = struct{}{}
			}
			for address, metadata := range oc.AccountMetadata {
				if len(metadata.GetValues()) != 0 {
					accounts[address] = struct{}{}
				}
			}
			action := req.GetApply().GetAction()
			if add := action.GetAddMetadata(); add.GetTarget().GetAccount() != nil && len(add.GetMetadata()) != 0 {
				accounts[add.GetTarget().GetAccount().GetAddr()] = struct{}{}
			}
			if del := action.GetDeleteMetadata(); del.GetTarget().GetAccount() != nil {
				address := del.GetTarget().GetAccount().GetAddr()
				accounts[address] = struct{}{}
			}
		}

		logsBefore := ls.logs.Len()

		if oc.OK {
			// Appended centrally rather than per handler: every committed
			// ledger-scoped order produces exactly one log, so a handler that
			// forgot would silently shorten the stream and mis-id every log
			// after it.
			if oc.Skipped != nil {
				ls.logs = ls.logs.Append(&logRecord{
					id:      uint64(ls.logs.Len()) + 1,
					kind:    "order_skipped",
					payload: canonicalSkippedLog(oc.Skipped),
				})
			} else {
				ls.appendLog(req, oc)
			}
		}

		if ls.logs.Len() > logsBefore {
			oc.LogID = uint64(ls.logs.Len())
			specialCells := map[VolumeKey]bool{}
			if selected[name] == nil {
				selected[name] = map[string]bool{}
			}
			for address := range accounts {
				if _, known := selected[name][address]; !known {
					selected[name][address] = ls.ephemeralCandidate(address, candidates[name])
				}
			}
			for key := range orderCells {
				if selected[name][key.Address] {
					specialCells[key] = true
				}
			}
			var ann volumeAnnotations
			if oc.Skipped == nil {
				purgeCells := map[VolumeKey]bool{}
				compiled := ls.compiled()
				base := g.Ledger(name)
				classificationBase := beforeOrder
				for key := range specialCells {
					state, known := cellLifetimes[name][key]
					if !known {
						state.persisted = base.volumes.Has(key)
					}
					if !state.persisted {
						classificationBase.volumes = classificationBase.volumes.Delete(key)
					}
					mode := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
					if typ := ls.match(key.Address, compiled); typ != nil {
						mode = typ.Persistence
					}
					if mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && (!known || state.mode != mode) {
						before := beforeOrder.vol(key)
						state.exempt = state.persisted && before.Input.Cmp(&before.Output) != 0
					}
					state.mode = mode
					cellLifetimes[name][key] = state
					if mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL || mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && state.persisted {
						purgeCells[key] = true
					}
				}
				purged := ls.purgeZeroBalance(purgeCells)
				closedCells := ls.closeEphemeralAccounts(accounts)
				ann = ls.classifyVolumes(&classificationBase, specialCells, purged)
				for key := range specialCells {
					state := cellLifetimes[name][key]
					if state.mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !state.persisted {
						delete(ann.newKept, key)
						delete(ann.purged, key)
						delete(ann.ephemeral, key)
					}
					state.persisted = ls.volumes.Has(key) && (state.mode != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || state.persisted)
					if !state.persisted {
						state.exempt = false
					}
					cellLifetimes[name][key] = state
				}

				ls.ephemeralEvicted += uint64(len(ann.purged) + len(ann.ephemeral) + closedCells)
				if writtenEpochs[name] == nil {
					writtenEpochs[name] = map[string]uint64{}
				}
				if closed := ls.settleIncarnations(orderCells, writtenEpochs[name]); len(closed) > 0 {
					ls.annotatePurgedAccounts(name, ls.logs.Len()-1, closed)
				}

				for key, state := range cellLifetimes[name] {
					if !ls.volumes.Has(key) {
						state.persisted = false
						state.exempt = false
						cellLifetimes[name][key] = state
					}
				}
			}

			orderTouches = append(orderTouches, orderTouch{ledger: name, logIdx: ls.logs.Len() - 1, cells: orderCells, annotations: ann})
		}
		// applyOne rebinds ls's persistent collections; write the updated value
		// back so the working copy sees the mutation.
		next.ledgers[name] = ls
		orders = append(orders, oc)

		if !oc.OK {
			// Atomic bulk: discard the working copy, nothing commits.
			return ApplyResult{OK: false, Reason: oc.Reason, State: g, Orders: orders}
		}
	}

	// End-of-bulk write-set semantics, per touched ledger: a TRANSIENT cell left
	// non-zero rejects the whole bulk; otherwise zero-balance EPHEMERAL/TRANSIENT
	// cells are purged.
	for name, cells := range touched {
		ls := next.ledgers[name]
		base := g.Ledger(name)

		if reason, violated := ls.transientViolation(cellLifetimes[name]); violated {
			return ApplyResult{OK: false, Reason: reason, State: g, Orders: orders}
		}

		ordinary := map[VolumeKey]bool{}
		for key := range cells {
			if !selected[name][key.Address] {
				ordinary[key] = true
			}
		}
		if reason, violated := ls.ordinaryTransientViolation(&base, ordinary); violated {
			return ApplyResult{OK: false, Reason: reason, State: g, Orders: orders}
		}
		purged := ls.purgeZeroBalance(ordinary)
		ordinaryAnnotations := ls.classifyVolumes(&base, ordinary, purged)
		for _, touch := range orderTouches {
			if touch.ledger != name {
				continue
			}
			ann := volumeAnnotations{purged: maps.Clone(ordinaryAnnotations.purged), newKept: maps.Clone(ordinaryAnnotations.newKept), ephemeral: maps.Clone(ordinaryAnnotations.ephemeral)}
			maps.Copy(ann.purged, touch.annotations.purged)
			maps.Copy(ann.newKept, touch.annotations.newKept)
			maps.Copy(ann.ephemeral, touch.annotations.ephemeral)
			ls.annotateLog(touch.logIdx, touch.cells, ann)
		}
		transient := map[VolumeKey]bool{}
		for key, state := range cellLifetimes[name] {
			if state.mode == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !state.persisted && ls.volumes.Has(key) {
				transient[key] = true
			}
		}
		compiled := ls.compiled()
		for key := range ordinary {
			if typ := ls.match(key.Address, compiled); typ != nil && typ.Persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !base.volumes.Has(key) {
				transient[key] = true
			}
		}
		ls.recordIndexedAddrs(transient, uint64(base.Txs().Len())+1)
		for key := range transient {
			ls.volumes = ls.volumes.Delete(key)
		}

		ls.ephemeralEvicted += uint64(len(ordinaryAnnotations.purged) + len(ordinaryAnnotations.ephemeral))
		ls.transientUsed += uint64(len(transient))

		next.ledgers[name] = ls
	}
	for name := range retired {
		delete(next.ledgers, name)
	}

	// Freeze the committed outcome so a later bulk with this key replays it. Only
	// the success path records an entry; a rejected keyed bulk leaves no frozen
	// outcome (the driver never replays a key whose bulk did not commit).
	if bulk.IdempotencyKey != "" {
		next.idempotency = next.idempotency.Set(bulk.IdempotencyKey, &frozenOutcome{
			requests: bulk.Requests,
			orders:   orders,
		})
	}

	return ApplyResult{OK: true, State: next, Orders: orders}
}

// RequestsEqual compares the modeled business intent of request slices. Chart
// actions have equivalent top-level and ledger-action wire forms, which admission
// normalizes before hashing. Preserve the ledger, payload and skip opt-ins while
// comparing those forms independently of the production converter.
func RequestsEqual(a, b []*servicepb.Request) bool {
	if len(a) != len(b) {
		return false
	}

	for i := range a {
		if !canonicalIdempotencyRequest(a[i]).EqualVT(canonicalIdempotencyRequest(b[i])) {
			return false
		}
	}

	return true
}

func canonicalIdempotencyRequest(req *servicepb.Request) *servicepb.Request {
	var ledger string
	var action *servicepb.LedgerAction
	switch r := req.GetType().(type) {
	case *servicepb.Request_AddAccountType:
		ledger = r.AddAccountType.GetLedger()
		action = &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddAccountType{AddAccountType: &servicepb.AddAccountTypeRequest{AccountType: r.AddAccountType.GetAccountType()}}}
	case *servicepb.Request_RemoveAccountType:
		ledger = r.RemoveAccountType.GetLedger()
		action = &servicepb.LedgerAction{Data: &servicepb.LedgerAction_RemoveAccountType{RemoveAccountType: &servicepb.RemoveAccountTypeRequest{Name: r.RemoveAccountType.GetName()}}}
	case *servicepb.Request_SetDefaultEnforcementMode:
		ledger = r.SetDefaultEnforcementMode.GetLedger()
		action = &servicepb.LedgerAction{Data: &servicepb.LedgerAction_SetDefaultEnforcementMode{SetDefaultEnforcementMode: &servicepb.SetDefaultEnforcementModeRequest{EnforcementMode: r.SetDefaultEnforcementMode.GetEnforcementMode()}}}
	default:
		return req
	}

	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{Ledger: ledger, Action: action}}}
}

// LogIDs returns the ledger-local ids of every committed log, ascending. The
// stream is dense from 1, so this is 1..Len() — returned explicitly so callers
// need not depend on that density holding.
func (s LedgerState) LogIDs() []uint64 {
	out := make([]uint64, 0, s.logs.Len())
	for i := range s.logs.Len() {
		out = append(out, s.logs.Get(i).id)
	}

	return out
}

// logKindFor names the LedgerLogPayload arm a committed request produces, or
// "" for a request that appends nothing to the ledger log stream. It is
// derived from the request rather than declared by each apply* handler, so a
// new request type cannot silently append a log of the wrong kind — or, if it
// is unmodelled, reach the stream at all: the default panics in lockstep with
// applyOne's own unmodelled-request panic.
//
// Only orders processed through processApply join the stream. processApply is
// what consumes LedgerBoundaries.NextLogId, and the index builder folds a log
// into the per-ledger limb ListLogs reads only when its payload is the Apply
// arm. Ledger metadata is the exception: processAddLedgerMetadata and its
// delete twin are dispatched as their own LedgerScopedOrder and return a
// top-level SavedLedgerMetadata / DeletedLedgerMetadata payload, so they take
// no ledger-local id and never appear in ListLogs.
func logKindFor(req *servicepb.Request) string {
	req = chartRequest(req)
	switch r := req.GetType().(type) {
	case *servicepb.Request_SetDefaultEnforcementMode:
		return "updated_default_enforcement_mode"
	case *servicepb.Request_AddAccountType:
		return "added_account_type"
	case *servicepb.Request_RemoveAccountType:
		return "removed_account_type"
	case *servicepb.Request_SaveLedgerMetadata, *servicepb.Request_DeleteLedgerMetadata:
		return ""
	case *servicepb.Request_SetMetadataFieldType:
		return "set_metadata_field_type"
	case *servicepb.Request_RemoveMetadataFieldType:
		return "removed_metadata_field_type"
	case *servicepb.Request_CreateIndex:
		return "create_index"
	case *servicepb.Request_DropIndex:
		return "drop_index"
	case *servicepb.Request_CreatePreparedQuery,
		*servicepb.Request_UpdatePreparedQuery,
		*servicepb.Request_DeletePreparedQuery:
		// Prepared-query orders return a TOP-LEVEL LogPayload arm
		// (created/updated/deleted_prepared_query), not the Apply arm, so like
		// ledger metadata they take no ledger-local log id and never appear in
		// ListLogs. Naming a kind here would consume an id and shift every
		// subsequent log's id past the server's.
		return ""
	case *servicepb.Request_SaveNumscript:
		// Same as prepared queries: a top-level SavedNumscript payload.
		return ""
	case *servicepb.Request_Apply:
		switch r.Apply.GetAction().GetData().(type) {
		case *servicepb.LedgerAction_SetDefaultEnforcementMode:
			return "updated_default_enforcement_mode"
		case *servicepb.LedgerAction_CreateTransaction, *servicepb.LedgerAction_ExecuteNumscript:
			return "created_transaction"
		case *servicepb.LedgerAction_AddMetadata:
			return "saved_metadata"
		case *servicepb.LedgerAction_DeleteMetadata:
			return "deleted_metadata"
		case *servicepb.LedgerAction_RevertTransaction:
			return "reverted_transaction"
		}
	}

	panic(fmt.Sprintf("model: no log kind for request %T", req.GetType()))
}

// logPayloadFor renders the payload a committed request implies, canonically,
// so a served log can be held to it field for field (CanonicalServedLogPayload
// renders the served side into the same shape — the two must agree).
//
// Transaction logs render empty: their content is server-assigned and is
// validated against the model's transaction records by the ListTransactions
// path, which compares ids, references, revert relationships and stamps.
func logPayloadFor(req *servicepb.Request) string {
	req = chartRequest(req)
	switch r := req.GetType().(type) {
	case *servicepb.Request_SetDefaultEnforcementMode:
		return "mode=" + strconv.Itoa(int(r.SetDefaultEnforcementMode.GetEnforcementMode()))
	case *servicepb.Request_AddAccountType:
		at := r.AddAccountType.GetAccountType()

		return "type=" + at.GetName() + "|pattern=" + at.GetPattern()
	case *servicepb.Request_RemoveAccountType:
		return "type=" + r.RemoveAccountType.GetName()
	case *servicepb.Request_SetMetadataFieldType:
		return "target=" + strconv.Itoa(int(r.SetMetadataFieldType.GetTargetType())) +
			"|key=" + r.SetMetadataFieldType.GetKey() +
			"|type=" + strconv.Itoa(int(r.SetMetadataFieldType.GetType()))
	case *servicepb.Request_RemoveMetadataFieldType:
		return "target=" + strconv.Itoa(int(r.RemoveMetadataFieldType.GetTargetType())) +
			"|key=" + r.RemoveMetadataFieldType.GetKey()
	case *servicepb.Request_CreateIndex:
		return "index=" + indexes.Canonical(r.CreateIndex.GetId())
	case *servicepb.Request_DropIndex:
		return "index=" + indexes.Canonical(r.DropIndex.GetId())
	case *servicepb.Request_Apply:
		switch a := r.Apply.GetAction().GetData().(type) {
		case *servicepb.LedgerAction_SetDefaultEnforcementMode:
			return "mode=" + strconv.Itoa(int(a.SetDefaultEnforcementMode.GetEnforcementMode()))
		case *servicepb.LedgerAction_AddMetadata:
			return "target=" + canonicalTarget(a.AddMetadata.GetTarget()) + "|" + canonicalMetadata(a.AddMetadata.GetMetadata())
		case *servicepb.LedgerAction_DeleteMetadata:
			return "target=" + canonicalTarget(a.DeleteMetadata.GetTarget()) + "|key=" + a.DeleteMetadata.GetKey()
		}
	}

	return ""
}

// CanonicalServedLogPayload renders a served log's payload the way
// logPayloadFor renders the request that produced it. Empty means the payload
// is one this rendering does not pin (a transaction).
func CanonicalServedLogPayload(data *commonpb.LedgerLogPayload) string {
	switch {
	case data.GetOrderSkipped() != nil:
		return canonicalSkippedLog(data.GetOrderSkipped())
	case data.GetUpdatedDefaultEnforcementMode() != nil:
		return "mode=" + strconv.Itoa(int(data.GetUpdatedDefaultEnforcementMode().GetEnforcementMode()))
	case data.GetAddedAccountType() != nil:
		at := data.GetAddedAccountType().GetAccountType()

		return "type=" + at.GetName() + "|pattern=" + at.GetPattern()
	case data.GetRemovedAccountType() != nil:
		return "type=" + data.GetRemovedAccountType().GetName()
	case data.GetSetMetadataFieldType() != nil:
		f := data.GetSetMetadataFieldType()

		return "target=" + strconv.Itoa(int(f.GetTargetType())) +
			"|key=" + f.GetKey() +
			"|type=" + strconv.Itoa(int(f.GetType()))
	case data.GetRemovedMetadataFieldType() != nil:
		f := data.GetRemovedMetadataFieldType()

		return "target=" + strconv.Itoa(int(f.GetTargetType())) + "|key=" + f.GetKey()
	case data.GetCreateIndex() != nil:
		created := data.GetCreateIndex()

		return "index=" + indexes.Canonical(created.GetId()) + renderIndexBinding(created.GetBoundType(), created.GetBoundTypeDeclared())
	case data.GetDropIndex() != nil:
		return "index=" + indexes.Canonical(data.GetDropIndex().GetId())
	case data.GetSavedMetadata() != nil:
		m := data.GetSavedMetadata()

		return "target=" + canonicalTarget(m.GetTarget()) + "|" + canonicalMetadata(m.GetMetadata())
	case data.GetDeletedMetadata() != nil:
		m := data.GetDeletedMetadata()

		return "target=" + canonicalTarget(m.GetTarget()) + "|key=" + m.GetKey()
	case data.GetAccountMetadataUpdated() != nil:
		return canonicalAccountMetadata(data.GetAccountMetadataUpdated().GetAccountMetadata())
	default:
		return ""
	}
}

// indexBinding renders the type a created index's first version binds to: the
// field's declared type for a metadata index, none for a builtin one.
func (s *LedgerState) indexBinding(id *commonpb.IndexID) string {
	meta := id.GetMetadata()
	if meta == nil {
		return renderIndexBinding(0, false)
	}

	t, declared := s.FieldTypeFor(meta.GetTarget(), meta.GetKey())

	return renderIndexBinding(t, declared)
}

func renderIndexBinding(t commonpb.MetadataType, declared bool) string {
	return "|bound=" + strconv.Itoa(int(t)) + "|declared=" + strconv.FormatBool(declared)
}

// canonicalTarget names a metadata target: an account by address, a
// transaction by id.
func canonicalTarget(t *commonpb.Target) string {
	if acct := t.GetAccount(); acct != nil {
		return "acct:" + acct.GetAddr()
	}

	return "tx:" + strconv.FormatUint(t.GetTransactionId(), 10)
}

// canonicalMetadata renders a metadata map key-sorted, values type-tagged
// (MetaValueString), so equality of the rendering is equality of the map.
func canonicalMetadata(m map[string]*commonpb.MetadataValue) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	sort.Strings(keys)

	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+MetaValueString(m[k]))
	}

	return strings.Join(parts, ",")
}

// appendLog records the log a committed request produced, if it produced one.
// The id is the stream's position, dense from 1.
func (s *LedgerState) appendLog(req *servicepb.Request, oc OrderResult) {
	rec := &logRecord{
		id:      uint64(s.logs.Len()) + 1,
		kind:    logKindFor(req),
		payload: logPayloadFor(req),
		txID:    oc.TxID,
	}
	if id := req.GetCreateIndex().GetId(); id != nil {
		rec.payload += s.indexBinding(id)
	}
	if oc.MetadataOnly {
		ct := CreateOf(req)
		rec.kind, rec.payload = "account_metadata_updated", canonicalAccountMetadata(oc.AccountMetadata)
		rec.template, rec.timestamp = ct.GetScriptReference().GetName(), ct.GetTimestamp()
	}
	if rec.kind == "" {
		return
	}

	s.logs = s.logs.Append(rec)
}

// volumeAnnotations are the three per-log volume lists the FSM derives at end
// of bulk (write_set_new_volumes.go): a purged cell that held a non-zero value
// before the order drained to zero, one that was created and zeroed inside the
// order is ephemeral, and a surviving cell that did not exist before is newly
// kept. Existence comes from map membership rather than the numeric value: a
// persisted {0, 0} cell already exists, while a purged cell is absent.
//
// transient holds the steady-state TRANSIENT cells, which carry no annotation.
type volumeAnnotations struct {
	purged    map[VolumeKey]bool
	newKept   map[VolumeKey]bool
	ephemeral map[VolumeKey]bool
	transient map[VolumeKey]bool
}

// classifyVolumes runs the model's copy of that partition over the cells this
// order touched in one ledger. purged names the cells purgeZeroBalance dropped;
// s is the post-purge state and base the pre-order one.
//
// A steady-state TRANSIENT cell — one matching a transient type whose pre-bulk
// value is absent or zero — is carved out: partitionVolumes files it under
// `transient`, which is neither `kept` nor `purged`, and only those two feed
// the annotation sets. Such a cell therefore carries no annotation whatever its
// closing balance.
func (s *LedgerState) classifyVolumes(base *LedgerState, touched, purged map[VolumeKey]bool) volumeAnnotations {
	out := volumeAnnotations{
		purged:    map[VolumeKey]bool{},
		newKept:   map[VolumeKey]bool{},
		ephemeral: map[VolumeKey]bool{},
		transient: map[VolumeKey]bool{},
	}

	compiled := s.compiled()

	for key := range touched {
		_, existed := base.volumes.Get(key)
		newCell := !existed

		if newCell {
			if t := s.match(key.Address, compiled); t != nil &&
				t.Persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
				out.transient[key] = true

				continue
			}
		}

		switch {
		case purged[key] && newCell:
			out.ephemeral[key] = true
		case purged[key]:
			out.purged[key] = true
		case newCell:
			// Not purged and not transient, so the cell is in the FSM's `kept`
			// partition — the only classification left for a first write.
			out.newKept[key] = true
		}
	}

	return out
}

// sortedVolumeKeys orders a cell map for stable hashing and rendering.
func sortedVolumeKeys[V any](cells map[VolumeKey]V) []VolumeKey {
	keys := make([]VolumeKey, 0, len(cells))
	for key := range cells {
		keys = append(keys, key)
	}

	sort.Slice(keys, func(a, b int) bool { return CompareVolumeKey(keys[a], keys[b]) < 0 })

	return keys
}

// renderTouchedVolumes names a set of cells the way the FSM orders them on a
// log: deduplicated, ascending by account, then asset, then color.
func renderTouchedVolumes(cells map[VolumeKey]bool) string {
	if len(cells) == 0 {
		return ""
	}

	keys := sortedVolumeKeys(cells)

	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, key.Address+":"+key.Asset+":"+key.Color)
	}

	return strings.Join(parts, ",")
}

// annotateLog hangs one order's share of the bulk's volume classification on
// the log it produced: the cells IT touched, intersected with each class.
func (s *LedgerState) annotateLog(idx int, cells map[VolumeKey]bool, ann volumeAnnotations) {
	intersect := func(set map[VolumeKey]bool) map[VolumeKey]bool {
		out := map[VolumeKey]bool{}
		for key := range cells {
			if set[key] {
				out[key] = true
			}
		}

		return out
	}

	rec := *s.logs.Get(idx)
	rec.purged = renderTouchedVolumes(intersect(ann.purged))
	rec.newKept = renderTouchedVolumes(intersect(ann.newKept))
	rec.ephemeral = renderTouchedVolumes(intersect(ann.ephemeral))
	s.logs = s.logs.Set(idx, &rec)
}

// applyOne mutates the (already-forked) working state for one request and
// returns its predicted outcome, recording touched volume cells.
func (s *LedgerState) applyOne(req *servicepb.Request, touched map[VolumeKey]bool, batchInitialTxCount uint64) OrderResult {
	req = chartRequest(req)
	switch r := req.GetType().(type) {
	case *servicepb.Request_SetDefaultEnforcementMode:
		s.defaultEnforcementMode = r.SetDefaultEnforcementMode.GetEnforcementMode()

		return OrderResult{OK: true}
	case *servicepb.Request_AddAccountType:
		at := r.AddAccountType.GetAccountType()
		name := at.GetName()
		segments, err := accounttype.ParsePattern(at.GetPattern())
		if err != nil {
			return OrderResult{Reason: domain.ErrReasonInvalidPattern}
		}
		if err := accounttype.ValidateSegmentTypes(segments, at.GetSegmentTypes()); err != nil {
			return OrderResult{Reason: domain.ErrReasonInvalidPattern}
		}
		if s.types.Has(name) {
			return OrderResult{Reason: domain.ErrReasonAccountTypeAlreadyExists}
		}

		for _, existing := range s.types.All() {
			existingSegments, err := accounttype.ParsePattern(existing.Pattern)
			if err == nil && accounttype.PatternsConflict(segments, existingSegments) {
				return OrderResult{Reason: domain.ErrReasonAccountTypeConflict}
			}
		}

		s.types = s.types.Set(name, typeStateOf(name, at))
		s.compiledChart = nil

		return OrderResult{OK: true}

	case *servicepb.Request_RemoveAccountType:
		name := r.RemoveAccountType.GetName()
		if !s.types.Has(name) {
			return OrderResult{Reason: domain.ErrReasonAccountTypeNotFound}
		}

		s.types = s.types.Delete(name)
		s.compiledChart = nil

		return OrderResult{OK: true}

	case *servicepb.Request_SaveLedgerMetadata:
		return s.applySaveLedgerMetadata(r.SaveLedgerMetadata)

	case *servicepb.Request_DeleteLedgerMetadata:
		return s.applyDeleteLedgerMetadata(r.DeleteLedgerMetadata)

	case *servicepb.Request_SetMetadataFieldType:
		return s.applySetMetadataFieldType(r.SetMetadataFieldType)

	case *servicepb.Request_RemoveMetadataFieldType:
		return s.applyRemoveMetadataFieldType(r.RemoveMetadataFieldType)

	case *servicepb.Request_CreateIndex:
		return s.applyCreateIndex(r.CreateIndex)

	case *servicepb.Request_DropIndex:
		return s.applyDropIndex(r.DropIndex)

	case *servicepb.Request_CreatePreparedQuery:
		return s.applyCreatePreparedQuery(r.CreatePreparedQuery)

	case *servicepb.Request_UpdatePreparedQuery:
		return s.applyUpdatePreparedQuery(r.UpdatePreparedQuery)

	case *servicepb.Request_DeletePreparedQuery:
		return s.applyDeletePreparedQuery(r.DeletePreparedQuery)

	case *servicepb.Request_SaveNumscript:
		return s.applySaveNumscript(r.SaveNumscript)

	case *servicepb.Request_Apply:
		switch a := r.Apply.GetAction().GetData().(type) {
		case *servicepb.LedgerAction_SetDefaultEnforcementMode:
			s.defaultEnforcementMode = a.SetDefaultEnforcementMode.GetEnforcementMode()

			return OrderResult{OK: true}
		case *servicepb.LedgerAction_CreateTransaction:
			return s.applyTransaction(a.CreateTransaction, touched, false)
		case *servicepb.LedgerAction_ExecuteNumscript:
			return s.applyTransaction(CreateOf(req), touched, true)
		case *servicepb.LedgerAction_AddMetadata:
			return s.applyAddMetadata(a.AddMetadata)
		case *servicepb.LedgerAction_DeleteMetadata:
			return s.applyDeleteMetadata(a.DeleteMetadata)
		case *servicepb.LedgerAction_RevertTransaction:
			return s.applyRevert(a.RevertTransaction, touched, batchInitialTxCount)
		default:
			// The generator emits only the actions above; any other is unmodeled
			// — fail loudly, the generator and model must stay in lockstep.
			panic(fmt.Sprintf("model: unmodeled LedgerApply action %T", r.Apply.GetAction().GetData()))
		}

	default:
		// The generator emits only Add/RemoveAccountType and Apply; any other
		// top-level request is unmodeled.
		panic(fmt.Sprintf("model: unmodeled request type %T", req.GetType()))
	}
}

// applyTransaction predicts a CreateTransaction, matching the server's FSM
// rejection order (empty payloads are rejected earlier, at admission — see
// Apply): a duplicate reference is rejected first (processor_transaction.go,
// before produce()); then the server produces the postings — applying the
// per-posting balance floor (a non-forced debit from a non-world account may not
// exceed its running balance — see applyPostings) — BEFORE it validates account
// types (produce() then validatePostingsAgainstAccountTypes). So an underfunded
// transaction reports INSUFFICIENT_FUNDS even when an address also fails the
// chart; match that order — floor first, then STRICT chart enforcement.
//
// execute marks an ExecuteNumscript, whose posting-less script may commit
// account metadata alone (applyMetadataOnly).
func (s *LedgerState) applyTransaction(ct *servicepb.CreateTransactionPayload, touched map[VolumeKey]bool, execute bool) OrderResult {
	// A reference must be unique; the FSM checks this first, before producing
	// postings or enforcing the chart, so a duplicate wins over any floor/chart
	// issue the same transaction might also have.
	ref := ct.GetReference()
	if ref != "" && s.txByRef.Has(ref) {
		return OrderResult{Reason: domain.ErrReasonTransactionReferenceConflict}
	}

	scripted := IsScripted(ct)
	postings := ct.GetPostings()
	metadata := ct.GetMetadata()
	accountMetadata := ct.GetAccountMetadata()

	var pcv map[VolumeKey]VolumePair
	if scripted {
		product, produced, reason := s.produceScript(ct, touched)
		if reason != "" {
			return OrderResult{Reason: reason}
		}

		if len(product.postings) == 0 {
			if execute {
				return s.applyMetadataOnly(ct, product)
			}

			return OrderResult{Reason: domain.ErrEmptyTransaction.Reason()}
		}

		if reason := validatePostingFields(product.postings); reason != "" {
			return OrderResult{Reason: reason}
		}

		postings, pcv = product.postings, produced
		metadata, accountMetadata = mergeScriptMetadata(ct, product)
	} else {
		var reason string
		pcv, reason = s.applyPostings(postings, ct.GetForce(), touched)
		if reason != "" {
			return OrderResult{Reason: reason}
		}
	}

	if s.chartRejects(postings) {
		return OrderResult{Reason: domain.ErrReasonAccountNotMatchingType}
	}

	if reason := s.accountMetadataAddressReason(accountMetadata); reason != "" {
		return OrderResult{Reason: reason}
	}
	for account, mm := range accountMetadata {
		for key, val := range mm.GetValues() {
			s.setAccountMeta(MetaKey{Address: account, Key: key}, val)
		}
	}

	var template string
	if scripted {
		template = ct.GetScriptReference().GetName()
	}

	// Append to the log; the id is its 1-based position. Metadata is stored
	// verbatim (the declared type is applied only on read) and echoed on the
	// CreatedTransaction log.
	id := uint64(s.txs.Len()) + 1
	s.txs = s.txs.Append(&txRecord{
		id:        id,
		reference: ref,
		postings:  postings,
		metadata:  metadata,
		timestamp: ct.GetTimestamp(),
		pcv:       pcv,
		scripted:  scripted,
		template:  template,
	})
	if ref != "" {
		s.txByRef = s.txByRef.Set(ref, int(id))
	}

	var meta *metaEffect
	if len(metadata) > 0 {
		meta = &metaEffect{saved: metadata}
	}

	return OrderResult{OK: true, PCV: pcv, Meta: meta, TxID: id, Postings: postings, AccountMetadata: accountMetadata}
}

// accountMetadataAddressReason matches the processor's stable
// address-then-chart validation order over account metadata targets.
func (s *LedgerState) accountMetadataAddressReason(accountMetadata map[string]*commonpb.MetadataMap) string {
	compiled := s.compiled()
	for _, account := range slices.Sorted(maps.Keys(accountMetadata)) {
		if err := domain.ValidateAccountAddress(account); err != nil {
			return err.Reason()
		}
		if s.defaultEnforcementMode == commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT &&
			len(compiled) > 0 && account != "world" && s.match(account, compiled) == nil {
			return domain.ErrReasonAccountNotMatchingType
		}
	}

	return ""
}

// applyRevert predicts a RevertTransaction: it reverses the original postings
// (swap source/destination), enforces the chart on them, applies the balance
// floor unless force is set (see applyPostings), moves the volumes, marks the
// original reverted, and consumes a new transaction id for the revert itself.
func (s *LedgerState) applyRevert(
	rt *servicepb.RevertTransactionPayload,
	touched map[VolumeKey]bool,
	batchInitialTxCount uint64,
) OrderResult {
	id := rt.GetTransactionId()
	if id == 0 || id > uint64(s.txs.Len()) {
		// Unknown id (past the log frontier); the server rejects with
		// TRANSACTION_NOT_FOUND. The generator targets committed transactions, so
		// in commit order this is unreachable, but a candidate-base ordering may
		// not have applied the create yet.
		return OrderResult{Reason: domain.ErrReasonTransactionNotFound}
	}

	orig := s.txs.Get(int(id - 1))

	// Check order mirrors processRevertTransaction: the already-reverted check
	// runs before the target-observation comparison that yields
	// REVERT_TARGET_CREATED_IN_BATCH. No input reaches both today — a target the
	// batch creates cannot already be reverted, since the first revert rejects
	// the whole batch — but keeping the model's order aligned means a future
	// fixture cannot make them disagree.
	if orig.reverted {
		return OrderResult{Reason: domain.ErrReasonTransactionAlreadyReverted}
	}

	if id > batchInitialTxCount {
		// The target is created by an earlier order in this same batch. Admission
		// resolves a revert's original postings from the local store only, and
		// the bulk overlay does not carry transactions the batch itself creates,
		// so it cannot declare the volume coverage apply needs. The server
		// rejects the whole batch permanently rather than retryably: rejecting it
		// un-creates the target, so an identical retry reproduces the same
		// observation.
		return OrderResult{Reason: domain.ErrReasonRevertTargetCreatedInBatch}
	}

	reversed := make([]*commonpb.Posting, len(orig.postings))
	for i, p := range orig.postings {
		reversed[len(orig.postings)-1-i] = &commonpb.Posting{
			Source:      p.GetDestination(),
			Destination: p.GetSource(),
			Amount:      p.GetAmount(),
			Asset:       p.GetAsset(),
			Color:       p.GetColor(),
		}
	}

	if s.chartRejects(reversed) {
		return OrderResult{Reason: domain.ErrReasonAccountNotMatchingType}
	}

	pcv, reason := s.applyPostings(reversed, rt.GetForce(), touched)
	if reason != "" {
		return OrderResult{Reason: reason}
	}

	// A plain revert stamps the server's current date (nil here — unpredictable,
	// so reads skip it). With at_effective_date the revert inherits the original's
	// timestamp (processor_revert_transaction.go), which the model knows iff the
	// original carried a user-supplied one; otherwise it too is a server date (nil).
	var revertTS *commonpb.Timestamp
	if rt.GetAtEffectiveDate() {
		revertTS = orig.timestamp
	}

	revertID := uint64(s.txs.Len()) + 1

	// Mark the original reverted (replace, don't mutate), then append the revert
	// itself as a new unreferenced transaction carrying the reversed postings and
	// any metadata the revert set. The reverted_at stamped on the original is the
	// compensating transaction's timestamp (processor_revert_transaction.go).
	reverted := *orig
	reverted.reverted = true
	reverted.revertedBy = revertID
	reverted.revertedAt = revertTS
	reverted.changed = true
	s.txs = s.txs.Set(int(id-1), &reverted)

	s.txs = s.txs.Append(&txRecord{
		id:                 revertID,
		postings:           reversed,
		metadata:           rt.GetMetadata(),
		timestamp:          revertTS,
		revertsTransaction: orig.id,
		pcv:                pcv,
	})

	return OrderResult{
		OK:     true,
		PCV:    pcv,
		TxID:   revertID,
		Revert: &revertEffect{revertedID: orig.id, postings: reversed},
	}
}

// chartRejects reports whether any non-world address in postings fails to match
// the chart. Enforcement only applies once the chart is non-empty (the server's
// validateAccountAgainstAccountTypes short-circuits on an empty chart); the
// current ledger default controls rejection of unmatched accounts.
func (s *LedgerState) chartRejects(postings []*commonpb.Posting) bool {
	if s.defaultEnforcementMode != commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT {
		return false
	}
	compiled := s.compiled()
	if len(compiled) == 0 {
		return false
	}

	for _, p := range postings {
		for _, addr := range []string{p.GetSource(), p.GetDestination()} {
			if addr == "world" {
				continue
			}
			if s.match(addr, compiled) == nil {
				return true
			}
		}
	}

	return false
}

// applyPostings accumulates postings into volumes (source.output += amount,
// destination.input += amount) read-modify-write per cell so postings touching
// the same cell compose, returning the post-commit volumes of the touched cells.
// applyPostings folds postings into the running volumes in order and returns the
// per-cell post-commit volumes. A non-forced debit from a non-world account is
// held to its balance floor (input - output): if the amount exceeds it the whole
// bulk is rejected with INSUFFICIENT_FUNDS (returned reason != ""). The floor is
// evaluated against the running volumes, so an earlier posting in the same bulk
// can fund a later source — mirroring applyPosting in processor_posting.go.
func (s *LedgerState) applyPostings(postings []*commonpb.Posting, force bool, touched map[VolumeKey]bool) (map[VolumeKey]VolumePair, string) {
	return s.applyPostingsInto(map[VolumeKey]VolumePair{}, postings, force, touched)
}

// applyPostingsInto is applyPostings accumulating into an existing pcv map.
func (s *LedgerState) applyPostingsInto(pcv map[VolumeKey]VolumePair, postings []*commonpb.Posting, force bool, touched map[VolumeKey]bool) (map[VolumeKey]VolumePair, string) {
	bump := func(key VolumeKey, inputDelta, outputDelta *uint256.Int) {
		cur := s.vol(key)
		cur.Input.Add(&cur.Input, inputDelta)
		cur.Output.Add(&cur.Output, outputDelta)
		s.volumes = s.volumes.Set(key, cur)
		touched[key] = true
		pcv[key] = cur
	}

	var zero uint256.Int
	for _, p := range postings {
		var amt uint256.Int
		p.GetAmount().IntoUint256(&amt)
		asset, color := p.GetAsset(), p.GetColor()
		srcKey := VolumeKey{Address: p.GetSource(), Asset: asset, Color: color}
		src := s.vol(srcKey)

		var sum uint256.Int
		if !force && p.GetSource() != "world" {
			if _, overflow := sum.AddOverflow(&src.Output, &amt); overflow || src.Input.Lt(&sum) {
				return pcv, domain.ErrReasonInsufficientFunds
			}
		} else if _, overflow := sum.AddOverflow(&src.Output, &amt); overflow {
			// world / force skip the floor, but the source Output still cannot
			// overflow — processor_posting.go rejects the order (#321).
			return pcv, domain.ErrReasonVolumeOverflow
		}

		// The destination Input can never overflow either.
		dstKey := VolumeKey{Address: p.GetDestination(), Asset: asset, Color: color}
		dst := s.vol(dstKey)
		if _, overflow := sum.AddOverflow(&dst.Input, &amt); overflow {
			return pcv, domain.ErrReasonVolumeOverflow
		}

		bump(srcKey, &zero, &amt)
		bump(dstKey, &amt, &zero)
	}

	return pcv, ""
}

// recordIndexedAddrs stamps every transaction this bulk appended (ids in
// (firstNew-1, len(txs)]) with its account→tx index membership: for each
// posting side, the (account, role) pair is indexed unless the posting's cell
// is steady-state TRANSIENT at end of bulk — mirroring the builder's
// AppliedProposal transient set. EPHEMERAL purges and grandfathered TRANSIENT
// drains retain mappings. Exact transaction queries read those mappings without
// requiring current account existence. The any-role index is
// the union of the two sides, so only source/destination bits are stored.
// Replacing the records is safe: they were allocated by this Apply, so no
// older clone aliases them.
func (s *LedgerState) recordIndexedAddrs(transient map[VolumeKey]bool, firstNew uint64) {
	for id := firstNew; id <= uint64(s.txs.Len()); id++ {
		rec := *s.txs.Get(int(id - 1))
		rec.indexedAddrs = map[string]uint8{}

		for _, p := range rec.postings {
			if !transient[VolumeKey{Address: p.GetSource(), Asset: p.GetAsset(), Color: p.GetColor()}] {
				rec.indexedAddrs[p.GetSource()] |= AddrIndexedSource
			}

			if !transient[VolumeKey{Address: p.GetDestination(), Asset: p.GetAsset(), Color: p.GetColor()}] {
				rec.indexedAddrs[p.GetDestination()] |= AddrIndexedDestination
			}
		}

		s.txs = s.txs.Set(int(id-1), &rec)
	}
}

// applyAddMetadata predicts a SaveMetadata, dispatching on the target. Metadata
// lives outside the volume table but participates in account lifetime cleanup.
func (s *LedgerState) applyAddMetadata(cmd *commonpb.SaveMetadataCommand) OrderResult {
	switch t := cmd.GetTarget().GetTarget().(type) {
	case *commonpb.Target_Account:
		return s.applyAddAccountMetadata(t.Account.GetAddr(), cmd.GetMetadata())
	case *commonpb.Target_TransactionId:
		return s.applyAddTxMetadata(t.TransactionId, cmd.GetMetadata())
	default:
		panic(fmt.Sprintf("model: AddMetadata target %T is unmodeled", cmd.GetTarget().GetTarget()))
	}
}

// applyAddAccountMetadata sets account metadata last-writer-wins, under STRICT
// chart enforcement on the address when the ledger default is STRICT.
func (s *LedgerState) applyAddAccountMetadata(addr string, md map[string]*commonpb.MetadataValue) OrderResult {
	compiled := s.compiled()
	if s.defaultEnforcementMode == commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT && len(compiled) > 0 && addr != "world" && s.match(addr, compiled) == nil {
		return OrderResult{Reason: domain.ErrReasonAccountNotMatchingType}
	}

	saved := make(map[string]*commonpb.MetadataValue, len(md))

	for key, val := range md {
		s.setAccountMeta(MetaKey{Address: addr, Key: key}, val)
		saved[key] = val
	}

	return OrderResult{OK: true, Meta: &metaEffect{saved: saved}}
}

// applyAddTxMetadata sets transaction metadata last-writer-wins on a transaction
// addressed by id. An unknown id rejects with TRANSACTION_NOT_FOUND.
func (s *LedgerState) applyAddTxMetadata(id uint64, md map[string]*commonpb.MetadataValue) OrderResult {
	if id == 0 || id > uint64(s.txs.Len()) {
		return OrderResult{Reason: domain.ErrReasonTransactionNotFound}
	}

	old := s.txs.Get(int(id - 1))
	meta := make(map[string]*commonpb.MetadataValue, len(old.metadata)+len(md))
	maps.Copy(meta, old.metadata)
	maps.Copy(meta, md) // last-writer-wins
	// Replace (don't mutate) so forks sharing the pointer are unaffected; a
	// value copy carries every field, including the revert relationships.
	updated := *old
	updated.metadata = meta
	for key, value := range md {
		if prev, ok := old.metadata[key]; !ok || !prev.EqualVT(value) {
			updated.changed = true
		}
	}
	s.txs = s.txs.Set(int(id-1), &updated)

	return OrderResult{OK: true, Meta: &metaEffect{saved: md}}
}

// applyDeleteMetadata predicts a DeleteMetadata, dispatching on the target.
// Deleting a key the entity doesn't carry rejects with METADATA_NOT_FOUND; an
// unknown transaction id rejects with TRANSACTION_NOT_FOUND.
func (s *LedgerState) applyDeleteMetadata(cmd *commonpb.DeleteMetadataCommand) OrderResult {
	switch t := cmd.GetTarget().GetTarget().(type) {
	case *commonpb.Target_Account:
		mk := MetaKey{Address: t.Account.GetAddr(), Key: cmd.GetKey()}
		if !s.metadata.Has(mk) {
			return OrderResult{Reason: domain.ErrReasonMetadataNotFound}
		}

		s.metadata = s.metadata.Delete(mk)
		s.bulkMetaWritten = s.bulkMetaWritten.Set(mk.Address, true)

		return OrderResult{OK: true}
	case *commonpb.Target_TransactionId:
		id := t.TransactionId
		if id == 0 || id > uint64(s.txs.Len()) {
			return OrderResult{Reason: domain.ErrReasonTransactionNotFound}
		}

		old := s.txs.Get(int(id - 1))
		if _, exists := old.metadata[cmd.GetKey()]; !exists {
			return OrderResult{Reason: domain.ErrReasonMetadataNotFound}
		}

		meta := make(map[string]*commonpb.MetadataValue, len(old.metadata))
		maps.Copy(meta, old.metadata)
		delete(meta, cmd.GetKey())
		// Replace (don't mutate) so forks sharing the pointer are unaffected; a
		// value copy carries every field, including the revert relationships.
		updated := *old
		updated.metadata = meta
		updated.changed = true
		s.txs = s.txs.Set(int(id-1), &updated)

		return OrderResult{OK: true}
	default:
		panic(fmt.Sprintf("model: DeleteMetadata target %T is unmodeled", cmd.GetTarget().GetTarget()))
	}
}

// applySaveLedgerMetadata predicts a SaveLedgerMetadata: a last-writer-wins set of
// each key into the ledger's own metadata. Ledger metadata is keyed only by key
// (no account), so there is no chart enforcement.
func (s *LedgerState) applySaveLedgerMetadata(req *servicepb.SaveLedgerMetadataRequest) OrderResult {
	saved := make(map[string]*commonpb.MetadataValue, len(req.GetMetadata()))

	for key, val := range req.GetMetadata() {
		s.ledgerMeta = s.ledgerMeta.Set(key, val)
		saved[key] = val
	}

	return OrderResult{OK: true, Meta: &metaEffect{saved: saved}}
}

// applyDeleteLedgerMetadata predicts a DeleteLedgerMetadata: deleting a key the
// ledger doesn't carry rejects the bulk with METADATA_NOT_FOUND.
func (s *LedgerState) applyDeleteLedgerMetadata(req *servicepb.DeleteLedgerMetadataRequest) OrderResult {
	key := req.GetKey()
	if !s.ledgerMeta.Has(key) {
		return OrderResult{Reason: domain.ErrReasonMetadataNotFound}
	}

	s.ledgerMeta = s.ledgerMeta.Delete(key)

	return OrderResult{OK: true}
}

// applyCreateIndex records a newly created index as ambiguous (readiness unknown
// until the driver's poller confirms it READY). Creating one that already
// exists is rejected (EN-2009); the checks run in processCreateIndex's order,
// existence before target validation.
func (s *LedgerState) applyCreateIndex(req *servicepb.CreateIndexRequest) OrderResult {
	canonical := indexes.Canonical(req.GetId())
	if s.indexes.Has(canonical) {
		return OrderResult{Reason: domain.ErrReasonIndexAlreadyExists}
	}

	// A metadata index targets a declared schema field; creating one for an
	// undeclared (target, key) is rejected (validateIndexTarget).
	if meta, ok := req.GetId().GetKind().(*commonpb.IndexID_Metadata); ok {
		if !s.fieldTypes(meta.Metadata.GetTarget()).Has(meta.Metadata.GetKey()) {
			return OrderResult{Reason: domain.ErrReasonMetadataFieldNotInSchema}
		}
	}

	s.indexes = s.indexes.Set(canonical, false) // ambiguous: created, readiness not yet confirmed
	s.indexVersions = s.indexVersions.Set(canonical, 1)

	return OrderResult{OK: true}
}

// fieldTypes returns the declared-type map for a metadata target. Ledger-target
// declarations exist but have no index surface; unknown targets are the empty
// map (the caller treats every key as undeclared).
func (s *LedgerState) fieldTypes(target commonpb.TargetType) Map[string, commonpb.MetadataType] {
	switch target {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		return s.accountFieldTypes
	case commonpb.TargetType_TARGET_TYPE_LEDGER:
		return s.ledgerFieldTypes
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		return s.transactionFieldTypes
	default:
		return NewMap[string, commonpb.MetadataType](stringComparer{}, fieldTypeTerm("XF"))
	}
}

// preparedQueryPayloadReason is the payload validation a prepared-query create
// gets at admission and again in the FSM: presence, name, executable target,
// and the filter's write-time checks. Empty when the payload is valid.
func preparedQueryPayloadReason(q *commonpb.PreparedQuery) string {
	if q == nil {
		return domain.ErrPreparedQueryRequired.Reason()
	}

	if err := domain.ValidatePreparedQueryName(q.GetName()); err != nil {
		return err.Reason()
	}

	if !domain.IsPreparedQueryExecutableTarget(q.GetTarget()) {
		return domain.ErrPreparedQueryTargetUnsupported.Reason()
	}

	if err := domain.ValidateFilterForTarget(q.GetFilter(), q.GetTarget()); err != nil {
		return err.Reason()
	}

	return ""
}

// preparedQueryAdmissionReason mirrors admission's validateOrderPreparedQuery:
// a create's whole payload plus the admission-only filter shape gate, and the
// name and admission-only filter shape gate of an update; only the name of a
// delete. Empty when admission lets the request through.
//
// domain.ValidateFilterAdmissionShape is deliberately absent from
// preparedQueryPayloadReason, which also mirrors the FSM: the FSM does not run it.
func preparedQueryAdmissionReason(req *servicepb.Request) string {
	switch r := req.GetType().(type) {
	case *servicepb.Request_CreatePreparedQuery:
		if reason := preparedQueryPayloadReason(r.CreatePreparedQuery.GetQuery()); reason != "" {
			return reason
		}

		if err := domain.ValidateFilterAdmissionShape(r.CreatePreparedQuery.GetQuery().GetFilter()); err != nil {
			return err.Reason()
		}
	case *servicepb.Request_UpdatePreparedQuery:
		if r.UpdatePreparedQuery == nil || r.UpdatePreparedQuery.Target == nil {
			return domain.ErrPreparedQueryTargetRequired.Reason()
		}
		if err := domain.ValidatePreparedQueryName(r.UpdatePreparedQuery.GetName()); err != nil {
			return err.Reason()
		}
		if !domain.IsPreparedQueryExecutableTarget(r.UpdatePreparedQuery.GetTarget()) {
			return domain.ErrPreparedQueryTargetUnsupported.Reason()
		}
		if err := domain.ValidateFilterForTarget(r.UpdatePreparedQuery.GetFilter(), r.UpdatePreparedQuery.GetTarget()); err != nil {
			return err.Reason()
		}

		if err := domain.ValidateFilterAdmissionShape(r.UpdatePreparedQuery.GetFilter()); err != nil {
			return err.Reason()
		}
	case *servicepb.Request_DeletePreparedQuery:
		if err := domain.ValidatePreparedQueryName(r.DeletePreparedQuery.GetName()); err != nil {
			return err.Reason()
		}
	}

	return ""
}

// applyCreatePreparedQuery registers a new prepared query, mirroring
// processCreatePreparedQuery: payload validation, then ledger load (the caller
// already routed to an existing ledger), then the duplicate-name check. The
// validation gates call the very functions the FSM calls, and surface their own
// Reason, so the two cannot drift.
//
// A nil filter is accepted here exactly as the FSM accepts it and executes as
// the unfiltered universe.
//
// The stored definition is cloned so the model never aliases the request
// message: a later mutation of the submitted proto must not reach committed
// state.
func (s *LedgerState) applyCreatePreparedQuery(req *servicepb.CreatePreparedQueryRequest) OrderResult {
	if reason := preparedQueryPayloadReason(req.GetQuery()); reason != "" {
		return OrderResult{Reason: reason}
	}

	q := req.GetQuery()

	if s.preparedQueries.Has(q.GetName()) {
		return OrderResult{Reason: domain.ErrReasonPreparedQueryAlreadyExists}
	}

	s.preparedQueries = s.preparedQueries.Set(q.GetName(), q.CloneVT())

	return OrderResult{OK: true, PreparedQueryLog: &commonpb.LogPayload{
		Type: &commonpb.LogPayload_CreatedPreparedQuery{CreatedPreparedQuery: &commonpb.CreatedPreparedQueryLog{
			Ledger: req.GetLedger(),
			Query:  q.CloneVT(),
		}},
	}}
}

// applyUpdatePreparedQuery replaces a stored query's target and filter,
// mirroring processUpdatePreparedQuery's name, existence, and filter gates.
func (s *LedgerState) applyUpdatePreparedQuery(req *servicepb.UpdatePreparedQueryRequest) OrderResult {
	if err := domain.ValidatePreparedQueryName(req.GetName()); err != nil {
		return OrderResult{Reason: err.Reason()}
	}

	existing, ok := s.preparedQueries.Get(req.GetName())
	if !ok {
		return OrderResult{Reason: domain.ErrReasonPreparedQueryNotFound}
	}

	if !domain.IsPreparedQueryExecutableTarget(req.GetTarget()) {
		return OrderResult{Reason: domain.ErrPreparedQueryTargetUnsupported.Reason()}
	}

	if err := domain.ValidateFilterForTarget(req.GetFilter(), req.GetTarget()); err != nil {
		return OrderResult{Reason: err.Reason()}
	}

	updated := existing.CloneVT()
	updated.Filter = req.GetFilter().CloneVT()
	updated.Target = req.GetTarget()
	s.preparedQueries = s.preparedQueries.Set(req.GetName(), updated)

	return OrderResult{OK: true, PreparedQueryLog: &commonpb.LogPayload{
		Type: &commonpb.LogPayload_UpdatedPreparedQuery{UpdatedPreparedQuery: &commonpb.UpdatedPreparedQueryLog{
			Ledger:         req.GetLedger(),
			Name:           req.GetName(),
			PreviousFilter: existing.GetFilter().CloneVT(),
			NewFilter:      req.GetFilter().CloneVT(),
			PreviousTarget: existing.GetTarget().Enum(),
			NewTarget:      req.GetTarget().Enum(),
		}},
	}}
}

// applyDeletePreparedQuery removes a stored query, mirroring
// processDeletePreparedQuery. Unlike DropIndex, deleting an absent query is NOT
// a no-op: the FSM rejects it with PREPARED_QUERY_NOT_FOUND.
func (s *LedgerState) applyDeletePreparedQuery(req *servicepb.DeletePreparedQueryRequest) OrderResult {
	if err := domain.ValidatePreparedQueryName(req.GetName()); err != nil {
		return OrderResult{Reason: err.Reason()}
	}

	if !s.preparedQueries.Has(req.GetName()) {
		return OrderResult{Reason: domain.ErrReasonPreparedQueryNotFound}
	}

	s.preparedQueries = s.preparedQueries.Delete(req.GetName())

	return OrderResult{OK: true, PreparedQueryLog: &commonpb.LogPayload{
		Type: &commonpb.LogPayload_DeletedPreparedQuery{DeletedPreparedQuery: &commonpb.DeletedPreparedQueryLog{
			Ledger: req.GetLedger(),
			Name:   req.GetName(),
		}},
	}}
}

// applyDropIndex removes an index. Drop is instantaneous: once this order is in
// the committed prefix, a linearizable read issued after its response observes
// it gone. Dropping an absent index is a harmless no-op.
func (s *LedgerState) applyDropIndex(req *servicepb.DropIndexRequest) OrderResult {
	canonical := indexes.Canonical(req.GetId())
	s.indexes = s.indexes.Delete(canonical)
	s.indexVersions = s.indexVersions.Delete(canonical)
	s.retypeWindows = s.retypeWindows.Delete(canonical)

	return OrderResult{OK: true}
}

// applySetMetadataFieldType declares (or redeclares) a metadata field's type.
//
// Stored values are immutable: declaring a type only records the declared type
// and never rewrites stored values. The declared type is applied at read time, so
// a value survives any retype chain losslessly (a STRING "01" retyped INT64 then
// back to STRING still reads "01"). Always succeeds.
func (s *LedgerState) applySetMetadataFieldType(req *servicepb.SetMetadataFieldTypeRequest) OrderResult {
	// A retype of an indexed key opens a serving window: the index keeps
	// answering under the type it was built with until the background rewrite
	// switches, so both types stay legal until the driver observes the switch
	// on every replica. A CHAINED retype mid-window adds the type it
	// supersedes to the window's set: each rewrite switch advances the
	// replica's served version through that intermediate binding before the
	// next rewrite lands, so a query may legally observe any of them until
	// the driver proves the chain quiescent. CreateIndex requires a declared
	// field, so the previous type always exists here. Ledger-target keys have
	// no metadata index.
	if tt := req.GetTargetType(); tt == commonpb.TargetType_TARGET_TYPE_ACCOUNT || tt == commonpb.TargetType_TARGET_TYPE_TRANSACTION {
		canonical := indexes.Canonical(indexes.MetadataID(tt, req.GetKey()))
		if s.indexes.Has(canonical) {
			if oldType, declared := s.FieldTypeFor(tt, req.GetKey()); declared {
				mask, _ := s.retypeWindows.Get(canonical)
				s.retypeWindows = s.retypeWindows.Set(canonical, mask|1<<uint(oldType))
			}
		}
	}

	versionKey := indexes.Canonical(indexes.MetadataID(req.GetTargetType(), req.GetKey()))
	if version, ok := s.indexVersions.Get(versionKey); ok {
		s.indexVersions = s.indexVersions.Set(versionKey, version+1)
	}

	switch req.GetTargetType() {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		s.accountFieldTypes = s.accountFieldTypes.Set(req.GetKey(), req.GetType())
	case commonpb.TargetType_TARGET_TYPE_LEDGER:
		s.ledgerFieldTypes = s.ledgerFieldTypes.Set(req.GetKey(), req.GetType())
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		s.transactionFieldTypes = s.transactionFieldTypes.Set(req.GetKey(), req.GetType())
	default:
		panic(fmt.Sprintf("model: SetMetadataFieldType target %v is unmodeled", req.GetTargetType()))
	}

	return OrderResult{OK: true}
}

// applyRemoveMetadataFieldType drops a field's declared type. Stored values are
// untouched; without a declared type, reads no longer coerce the key. Removing an
// undeclared field is a no-op, matching the server. Always succeeds.
//
// A metadata index on the removed field cannot outlive its declaration — the
// server drops it in the same order (the RemovedMetadataFieldType log carries
// the DroppedIndex), so the model removes it too.
func (s *LedgerState) applyRemoveMetadataFieldType(req *servicepb.RemoveMetadataFieldTypeRequest) OrderResult {
	switch req.GetTargetType() {
	case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
		s.accountFieldTypes = s.accountFieldTypes.Delete(req.GetKey())
	case commonpb.TargetType_TARGET_TYPE_LEDGER:
		s.ledgerFieldTypes = s.ledgerFieldTypes.Delete(req.GetKey())
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		s.transactionFieldTypes = s.transactionFieldTypes.Delete(req.GetKey())
	default:
		panic(fmt.Sprintf("model: RemoveMetadataFieldType target %v is unmodeled", req.GetTargetType()))
	}

	removedCanonical := indexes.Canonical(indexes.MetadataID(req.GetTargetType(), req.GetKey()))
	s.indexes = s.indexes.Delete(removedCanonical)
	s.indexVersions = s.indexVersions.Delete(removedCanonical)
	s.retypeWindows = s.retypeWindows.Delete(removedCanonical)

	return OrderResult{OK: true}
}

// futureEphemeralCandidates conservatively includes attempted additions.
// Existing chart patterns are considered only when an address is first touched.
func futureEphemeralCandidates(requests []*servicepb.Request) map[string][]accounttype.CompiledType {
	candidates := make(map[string][]accounttype.CompiledType)
	add := func(ledger string, typ *commonpb.AccountType) {
		if typ.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			candidates[ledger] = append(candidates[ledger], accounttype.CompileTypes(map[string]*commonpb.AccountType{typ.GetName(): typ})...)
		}
	}
	for _, req := range requests {
		if created := req.GetCreateLedger(); created != nil {
			for _, typ := range created.GetAccountTypes() {
				add(created.GetName(), typ)
			}
		}
		if typ := chartRequest(req).GetAddAccountType().GetAccountType(); typ != nil {
			add(LedgerOf(req), typ)
		}
	}

	return candidates
}

// ephemeralCandidate ignores NORMAL overrides when checking for a hidden
// current EPHEMERAL fallback, just as a later removal can expose that fallback.
func (s *LedgerState) ephemeralCandidate(address string, future []accounttype.CompiledType) bool {
	if accounttype.FindMatchingType(address, future) != nil {
		return true
	}
	for _, typ := range s.types.All() {
		if typ.Persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			pattern, err := accounttype.ParsePattern(typ.Pattern)
			if err == nil {
				if _, matches := accounttype.MatchAddress(address, pattern); matches {
					return true
				}
			}
		}
	}

	return false
}

// ordinaryTransientViolation retains the original final-chart proposal check.
func (s *LedgerState) ordinaryTransientViolation(base *LedgerState, touched map[VolumeKey]bool) (string, bool) {
	compiled := s.compiled()
	for key := range touched {
		typ := s.match(key.Address, compiled)
		if typ == nil || typ.Persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			continue
		}
		prior := base.vol(key)
		if prior.Input.Cmp(&prior.Output) != 0 {
			continue
		}
		value := s.vol(key)
		if value.Input.Cmp(&value.Output) != 0 {
			return domain.ErrReasonTransientAccountNonZero, true
		}
	}

	return "", false
}

// volumeLifetime records the last volume-writing order's persistence mode.
// A chart-only or metadata-only order cannot retroactively classify its writes.
type volumeLifetime struct {
	mode      commonpb.AccountTypePersistence
	persisted bool
	exempt    bool
}

// transientViolation retains end-of-bulk zero-balance validation. A cell
// entering TRANSIENT with an existing nonzero held balance is grandfathered.
func (s *LedgerState) transientViolation(cells map[VolumeKey]volumeLifetime) (string, bool) {
	for key, state := range cells {
		if state.mode != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || state.exempt {
			continue
		}
		if pair, ok := s.volumes.Get(key); ok && pair.Input.Cmp(&pair.Output) != 0 {
			return domain.ErrReasonTransientAccountNonZero, true
		}
	}

	return "", false
}

// closeEphemeralAccounts removes current state only when no asset/color cell
// keeps the lifetime alive. Metadata-only births close at this boundary too.
// It returns how many volume cells the closures deleted.
func (s *LedgerState) closeEphemeralAccounts(touched map[string]struct{}) int {
	deleted := 0
	compiled := s.compiled()
	for address := range touched {
		matched := s.match(address, compiled)
		if matched == nil || matched.Persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			continue
		}
		live := false
		for key, volume := range s.volumes.From(VolumeKey{Address: address}) {
			if key.Address != address {
				break
			}
			if volume.Input.Cmp(&volume.Output) != 0 {
				live = true

				break
			}
		}
		if live {
			continue
		}
		for key := range s.volumes.From(VolumeKey{Address: address}) {
			if key.Address != address {
				break
			}
			s.volumes = s.volumes.Delete(key)
			deleted++
		}
		for key := range s.metadata.From(MetaKey{Address: address}) {
			if key.Address != address {
				break
			}
			s.metadata = s.metadata.Delete(key)
		}
	}

	return deleted
}

// purgeZeroBalance drops touched EPHEMERAL/TRANSIENT cells that landed at a zero
// balance, mirroring the server's post-commit write-set sweep (PR #151).
func (s *LedgerState) purgeZeroBalance(touched map[VolumeKey]bool) map[VolumeKey]bool {
	purged := map[VolumeKey]bool{}
	compiled := s.compiled()

	for key := range touched {
		vp, ok := s.volumes.Get(key)
		if !ok {
			continue
		}

		t := s.match(key.Address, compiled)
		if t == nil {
			continue
		}

		switch t.Persistence {
		case commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
			commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT:
			if vp.Input.Cmp(&vp.Output) == 0 {
				s.volumes = s.volumes.Delete(key)
				purged[key] = true
			}
		}
	}

	return purged
}

// setAccountMeta writes one account metadata entry and marks the account
// written by the current bulk.
func (s *LedgerState) setAccountMeta(key MetaKey, val *commonpb.MetadataValue) {
	s.metadata = s.metadata.Set(key, val)
	s.bulkMetaWritten = s.bulkMetaWritten.Set(key.Address, true)
}

// settleIncarnations applies a successful order's writes to account lifetimes
// after purge and closeEphemeralAccounts. Dates count writing proposals once
// per epoch; closure and rebirth use the chart and volumes at this order:
//   - an open lifetime records the write and takes the current persistence;
//   - otherwise any type but TRANSIENT opens the next epoch;
//   - an EPHEMERAL lifetime closes when no volume remains, so a metadata-only
//     write opens and closes one in the same order.
//
// A write that changes nothing (a zero amount, an identical metadata value)
// still counts.
func (s *LedgerState) settleIncarnations(volumeCells map[VolumeKey]bool, writtenEpochs map[string]uint64) []string {
	written := map[string]bool{}
	for key := range volumeCells {
		written[key.Address] = true
	}
	for addr := range s.bulkMetaWritten.All() {
		written[addr] = true
	}

	s.bulkMetaWritten = NewMap[string, bool](stringComparer{}, bulkWrittenTerm)

	var closed []string

	compiled := s.compiled()
	for _, addr := range slices.Sorted(maps.Keys(written)) {
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if t := s.match(addr, compiled); t != nil {
			persistence = t.Persistence
		}

		inc, _ := s.incarnations.Get(addr)
		switch {
		case inc.Open:
			if writtenEpochs[addr] != inc.Epoch {
				inc.Writes++
			}
		case persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT:
			inc = Incarnation{Epoch: inc.Epoch + 1, Writes: 1, Open: true}
		default:
			continue
		}
		writtenEpochs[addr] = inc.Epoch
		inc.Persistence = persistence

		if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && !s.holdsVolume(addr) {
			inc.Open = false
			inc.Writes = 0
			closed = append(closed, addr)
		}

		s.incarnations = s.incarnations.Set(addr, inc)
	}

	return closed
}

// annotatePurgedAccounts records the accounts closed by the order at idx.
func (s *LedgerState) annotatePurgedAccounts(name string, idx int, closed []string) {
	if idx < 0 {
		panic(fmt.Sprintf("oracle: ledger %q closed accounts %v without a log in the bulk", name, closed))
	}

	rec := *s.logs.Get(idx)
	rec.purgedAccounts = strings.Join(closed, ",")
	s.logs = s.logs.Set(idx, &rec)
}

// holdsVolume reports whether addr has at least one volume cell.
func (s *LedgerState) holdsVolume(addr string) bool {
	for k := range s.volumes.From(VolumeKey{Address: addr}) {
		return k.Address == addr
	}

	return false
}

func checkpointTerm(key string, id uint64) Digest {
	t := newTerm("QC")
	t.str(key)
	t.u64(id)

	return t.sum()
}

// WithQueryCheckpointLimit configures the replicated policy used by Apply.
// Zero means no cap, matching the unconfigured FSM policy.
func (g GlobalState) WithQueryCheckpointLimit(limit uint64) GlobalState {
	g.checkpointLimit = limit

	return g
}

// QueryCheckpointLimit returns the model's configured live checkpoint cap.
func (g GlobalState) QueryCheckpointLimit() uint64 { return g.checkpointLimit }

// NextQueryCheckpointID returns the ID the next successful create will assign.
func (g GlobalState) NextQueryCheckpointID() uint64 { return g.nextCheckpointID }

// QueryCheckpointIDs returns the live checkpoint IDs in ascending order.
func (g GlobalState) QueryCheckpointIDs() []uint64 {
	ids := make([]uint64, 0, g.checkpoints.Len())
	for _, id := range g.checkpoints.All() {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	return ids
}

// QueryCheckpointExists reports whether an ID remains live.
func (g GlobalState) QueryCheckpointExists(id uint64) bool {
	return g.checkpoints.Has(strconv.FormatUint(id, 10))
}

// QueryCheckpointSchedule returns the configured cron expression, or empty
// when automatic creation is disabled. Actual timer firings are not modeled.
func (g GlobalState) QueryCheckpointSchedule() string { return g.checkpointSchedule }

// applyCheckpoint handles cluster-scoped lifecycle orders without introducing
// a ledger or ledger-local log. Frozen business state belongs to the checker;
// the forward model only predicts deterministic registry and schedule effects.
func (g *GlobalState) applyCheckpoint(req *servicepb.Request) (OrderResult, bool) {
	switch r := req.GetType().(type) {
	case *servicepb.Request_CreateQueryCheckpoint:
		if g.checkpointLimit != 0 && uint64(g.checkpoints.Len()) >= g.checkpointLimit {
			return OrderResult{Reason: domain.ErrReasonCheckpointLimitReached}, true
		}
		id := g.nextCheckpointID
		g.nextCheckpointID++
		g.checkpoints = g.checkpoints.Set(strconv.FormatUint(id, 10), id)

		return OrderResult{OK: true, CheckpointID: id}, true
	case *servicepb.Request_DeleteQueryCheckpoint:
		id := r.DeleteQueryCheckpoint.GetCheckpointId()
		if id == 0 {
			return OrderResult{Reason: domain.ErrReasonCheckpointIDRequired}, true
		}
		if !g.QueryCheckpointExists(id) {
			return OrderResult{Reason: domain.ErrReasonCheckpointNotFound}, true
		}
		g.checkpoints = g.checkpoints.Delete(strconv.FormatUint(id, 10))

		return OrderResult{OK: true, CheckpointID: id}, true
	case *servicepb.Request_SetQueryCheckpointSchedule:
		parser := cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
		if _, err := parser.Parse(r.SetQueryCheckpointSchedule.GetCron()); err != nil {
			return OrderResult{Reason: domain.ErrReasonInvalidCronExpression}, true
		}
		g.checkpointSchedule = r.SetQueryCheckpointSchedule.GetCron()

		return OrderResult{OK: true}, true
	case *servicepb.Request_DeleteQueryCheckpointSchedule:
		g.checkpointSchedule = ""

		return OrderResult{OK: true}, true
	default:
		return OrderResult{}, false
	}
}

// Lifecycle returns an owned snapshot of an explicitly modeled ledger's identity.
// LiveLedgers names every ledger the state still holds, ascending. A deleted
// ledger is gone from it, so it is the membership a listing must serve.
func (g GlobalState) LiveLedgers() []string {
	var out []string
	for name, lc := range g.lifecycle.All() {
		if !lc.Deleted {
			out = append(out, name)
		}
	}

	slices.Sort(out)

	return out
}

func (g GlobalState) Lifecycle(name string) (LedgerLifecycle, bool) {
	lc, ok := g.lifecycle.Get(name)
	lc.MirrorSource = lc.MirrorSource.CloneVT()

	return lc, ok
}

// MaintenanceMode is the committed cluster setting. Admission and FSM apply
// reject business requests while enabled.
func (g GlobalState) MaintenanceMode() bool { return g.maintenance }

func allMaintenanceRequests(requests []*servicepb.Request) bool {
	for _, req := range requests {
		if req.GetSetMaintenanceMode() == nil {
			return false
		}
	}

	return true
}

func (g *GlobalState) applyLifecycle(req *servicepb.Request) (OrderResult, bool) {
	switch r := req.GetType().(type) {
	case *servicepb.Request_SetMaintenanceMode:
		g.maintenance = r.SetMaintenanceMode.GetEnabled()

		return OrderResult{OK: true}, true
	case *servicepb.Request_CreateLedger:
		name := r.CreateLedger.GetName()
		if lc, exists := g.lifecycle.Get(name); exists {
			if lc.Deleted {
				return OrderResult{Reason: domain.ErrReasonLedgerDeleted}, true
			}

			return OrderResult{Reason: domain.ErrReasonLedgerAlreadyExists}, true
		}
		if _, exists := g.ledgers[name]; exists {
			return OrderResult{Reason: domain.ErrReasonLedgerAlreadyExists}, true
		}
		ls := NewLedgerState()
		ls.defaultEnforcementMode = r.CreateLedger.GetDefaultEnforcementMode()
		names := slices.Sorted(maps.Keys(r.CreateLedger.GetAccountTypes()))
		parsedTypes := make(map[string][]accounttype.PatternSegment, len(names))
		for i, key := range names {
			at := r.CreateLedger.GetAccountTypes()[key]
			segments, err := accounttype.ParsePattern(at.GetPattern())
			if err != nil {
				return OrderResult{Reason: domain.ErrReasonInvalidPattern}, true
			}
			if err := accounttype.ValidateSegmentTypes(segments, at.GetSegmentTypes()); err != nil {
				return OrderResult{Reason: domain.ErrReasonInvalidPattern}, true
			}
			for _, existingKey := range names[:i] {
				if accounttype.PatternsConflict(segments, parsedTypes[existingKey]) {
					return OrderResult{Reason: domain.ErrReasonAccountTypeConflict}, true
				}
			}
			parsedTypes[key] = segments
			ls.types = ls.types.Set(key, typeStateOf(key, at))
		}
		for _, field := range r.CreateLedger.GetInitialSchema() {
			ls.applySetMetadataFieldType(&servicepb.SetMetadataFieldTypeRequest{Ledger: name, TargetType: field.GetTargetType(), Key: field.GetKey(), Type: field.GetType()})
		}
		for key, value := range r.CreateLedger.GetMetadata() {
			ls.ledgerMeta = ls.ledgerMeta.Set(key, value.CloneVT())
		}
		g.lifecycle = g.lifecycle.Set(name, LedgerLifecycle{Mode: r.CreateLedger.GetMode(), MirrorSource: r.CreateLedger.GetMirrorSource().CloneVT()})
		g.ledgers[name] = ls

		return OrderResult{OK: true}, true
	case *servicepb.Request_PromoteLedger:
		name := r.PromoteLedger.GetLedger()
		lc, exists := g.lifecycle.Get(name)
		if !exists {
			if _, implicit := g.ledgers[name]; !implicit {
				return OrderResult{Reason: domain.ErrReasonLedgerNotFound}, true
			}
			lc.Mode = commonpb.LedgerMode_LEDGER_MODE_NORMAL
		}
		if lc.Deleted {
			return OrderResult{Reason: domain.ErrReasonLedgerDeleted}, true
		}
		if lc.Mode != commonpb.LedgerMode_LEDGER_MODE_MIRROR {
			return OrderResult{Reason: domain.ErrReasonLedgerNotInMirrorMode}, true
		}
		lc.Mode = commonpb.LedgerMode_LEDGER_MODE_NORMAL
		lc.MirrorSource = nil
		g.lifecycle = g.lifecycle.Set(name, lc)

		return OrderResult{OK: true}, true
	case *servicepb.Request_DeleteLedger:
		name := r.DeleteLedger.GetName()
		lc, exists := g.lifecycle.Get(name)
		if exists && lc.Deleted {
			return OrderResult{OK: true}, true
		}
		if !exists {
			if _, implicit := g.ledgers[name]; !implicit {
				return OrderResult{Reason: domain.ErrReasonLedgerNotFound}, true
			}
			lc.Mode = commonpb.LedgerMode_LEDGER_MODE_NORMAL
		}
		lc.Deleted = true
		g.lifecycle = g.lifecycle.Set(name, lc)

		return OrderResult{OK: true}, true
	default:
		return OrderResult{}, false
	}
}

// SeedQueryCheckpoints initializes the cluster lifecycle baseline before model
// workers start. Inherited IDs count toward the cap but have no business-state
// snapshots in the checker. nextID includes deleted historical checkpoints.
// The caller must disable the inherited schedule before seeding.
func (g GlobalState) SeedQueryCheckpoints(ids []uint64, nextID uint64) GlobalState {
	if nextID == 0 {
		panic("model: checkpoint baseline next ID must be positive")
	}
	g.checkpoints = NewMap[string, uint64](stringComparer{}, checkpointTerm)
	for _, id := range ids {
		if id == 0 || id >= nextID {
			panic("model: live checkpoint ID outside baseline counter")
		}
		g.checkpoints = g.checkpoints.Set(strconv.FormatUint(id, 10), id)
	}
	g.nextCheckpointID = nextID
	g.checkpointSchedule = ""

	return g
}

// mirrorRefuses is the documented client-write contract of a mirror ledger
// (mirror.md, "Client writes on a mirror ledger"): business writes would
// diverge from the source, and a TRANSIENT account type would stall ingestion.
// Every other ledger-scoped request is local configuration and is accepted.
func mirrorRefuses(req *servicepb.Request) bool {
	if at := chartRequest(req).GetAddAccountType(); at != nil {
		return at.GetAccountType().GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
	}
	switch req.GetApply().GetAction().GetData().(type) {
	case *servicepb.LedgerAction_CreateTransaction,
		*servicepb.LedgerAction_ExecuteNumscript,
		*servicepb.LedgerAction_RevertTransaction,
		*servicepb.LedgerAction_AddMetadata,
		*servicepb.LedgerAction_DeleteMetadata:
		return true
	default:
		return false
	}
}

// mirrorCreateReason rejects a mirror ledger created with a TRANSIENT account
// type before the batch reaches Raft, for the same reason as mirrorRefuses.
func mirrorCreateReason(req *servicepb.Request) string {
	create := req.GetCreateLedger()
	if create.GetMode() != commonpb.LedgerMode_LEDGER_MODE_MIRROR {
		return ""
	}
	for _, at := range create.GetAccountTypes() {
		if at.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			return domain.ErrReasonValidation
		}
	}

	return ""
}
