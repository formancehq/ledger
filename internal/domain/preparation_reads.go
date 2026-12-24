package domain

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/zeebo/xxh3"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// AttributeKey appends a canonical key for coverage and preparation fingerprints.
type AttributeKey interface {
	AppendBytes(dst []byte) []byte
}

const (
	preparationFingerprintSize  = 8
	maxPreparationReadsPerOrder = 16 << 10
	maxPreparationReadsPerBatch = 512 << 10
)

const (
	PreparationCallsPerOrder = "attribute calls per order"
	PreparationCallsPerBatch = "attribute calls per batch"
)

// These domain tags are part of the persisted fingerprint format.
const (
	preparationReadKeyTag   byte = 0x01
	preparationReadValueTag byte = 0x02
)

func preparationKeyFingerprint(code byte, key AttributeKey) uint64 {
	var scratch [64]byte

	return PreparationKeyFingerprint(code, key.AppendBytes(scratch[:0]))
}

func PreparationKeyFingerprint(code byte, canonical []byte) uint64 {
	var scratch [64]byte
	input := append(scratch[:0], preparationReadKeyTag, code)
	input = binary.AppendUvarint(input, uint64(len(canonical)))

	return xxh3.Hash(append(input, canonical...))
}

func preparationValueFingerprint(value string, present bool) uint64 {
	var scratch [64]byte
	input := append(scratch[:0], preparationReadValueTag)
	if present {
		input = binary.AppendUvarint(input, uint64(len(value)))
		input = append(input, value...)
	}

	return xxh3.Hash(input)
}

// PreparationReadBudget bounds recording across all participating orders in an
// admission batch. One entry costs 18 bytes on the wire, including framing.
type PreparationReadBudget struct {
	recorded        int
	recordedCalls   int
	IndexAttributes bool
}

func (b *PreparationReadBudget) NewJournal() PreparationReadJournal {
	return b.ContinueJournal(0)
}

// ContinueJournal accounts for observations already recorded for this order.
// The batch budget already includes those observations.
func (b *PreparationReadBudget) ContinueJournal(previousReads int) PreparationReadJournal {
	return PreparationReadJournal{budget: b, previousReads: previousReads}
}

// PreparationReadJournal records or verifies an order's logical preparation
// reads. It compares call identity before lookup and records or checks the
// observation before returning it to the caller. Covered verification allows
// changed observations. Lookups always use the caller's covered scope.
// The zero value records reads and a nil journal disables verification.
type PreparationReadJournal struct {
	reads              [][]byte
	next               int
	verifying          bool
	retryOnDivergence  bool
	budget             *PreparationReadBudget
	previousReads      int
	verifyDuration     *time.Duration
	coverageIndex      PreparationCoverageIndex
	attributeCallLimit Describable

	allowChangedObservations bool
	coveredStart             int
	inputChanged             bool
	isCovered                func(byte, AttributeKey) bool
}

// PreparationCoverageIndex resolves the typed keys in the committed plan.
type PreparationCoverageIndex interface {
	MatchPreparationIndex(index uint32, code byte, key AttributeKey) (matches, valid bool)
}

func (j *PreparationReadJournal) SetCoverageIndex(index PreparationCoverageIndex) {
	if j != nil {
		j.coverageIndex = index
	}
}

// PreparationReadIndexCandidate identifies a cache-backed read before the
// proposal finalizer has replaced its key fingerprint with a plan index.
func PreparationReadIndexCandidate(entry []byte) (uint64, bool) {
	if len(entry) != 2*preparationFingerprintSize+1 {
		return 0, false
	}

	return binary.LittleEndian.Uint64(entry), true
}

func IndexPreparationRead(entry []byte, index uint32) []byte {
	encoded := make([]byte, 0, preparationFingerprintSize+5)
	encoded = binary.AppendUvarint(encoded, uint64(index))

	return append(encoded, entry[preparationFingerprintSize:2*preparationFingerprintSize]...)
}

// PreparationCallCandidate identifies an unbound access in a recording.
func PreparationCallCandidate(entry []byte) (raftcmdpb.AttributeCall, uint64, bool) {
	if len(entry) != 2*preparationFingerprintSize+2 {
		return 0, 0, false
	}
	call := raftcmdpb.AttributeCall(entry[2*preparationFingerprintSize+1])

	return call, binary.LittleEndian.Uint64(entry), true
}

func (j *PreparationReadJournal) SetAttributeCallLimit(limit Describable) {
	j.attributeCallLimit = limit
}

func (j *PreparationReadJournal) NextIsAttributeCall() bool {
	if j == nil {
		return false
	}
	if j.next >= len(j.reads) {
		return j.attributeCallLimit != nil
	}
	_, _, ok := raftcmdpb.DecodeAttributeCall(j.reads[j.next])

	return ok
}

// AttributeCall records or verifies an exact typed access before it reaches
// the store. A balance can change the operation's subsequent call sequence
// between admission and apply, so a different call requests readmission.
func (j *PreparationReadJournal) AttributeCall(call raftcmdpb.AttributeCall, code byte, key AttributeKey) Describable {
	if j == nil {
		return nil
	}
	if j.verifyDuration != nil {
		started := time.Now()
		defer func() { *j.verifyDuration += time.Since(started) }()
	}
	if !j.verifying {
		size := j.previousReads + len(j.reads) + 1
		if size > maxPreparationReadsPerOrder {
			return &ErrExecutionPlanTooLarge{Size: size, Limit: maxPreparationReadsPerOrder, Unit: PreparationCallsPerOrder}
		}
		if j.budget != nil {
			if j.budget.recordedCalls >= maxPreparationReadsPerBatch {
				return &ErrExecutionPlanTooLarge{Size: j.budget.recordedCalls + 1, Limit: maxPreparationReadsPerBatch, Unit: PreparationCallsPerBatch}
			}
			j.budget.recordedCalls++
		}
		entry := make([]byte, 2*preparationFingerprintSize+2)
		binary.LittleEndian.PutUint64(entry, preparationKeyFingerprint(code, key))
		entry[2*preparationFingerprintSize+1] = byte(call)
		j.reads = append(j.reads, entry)

		return nil
	}

	if j.next >= len(j.reads) {
		if j.attributeCallLimit != nil {
			return j.attributeCallLimit
		}

		return j.diverged("unexpected additional attribute call")
	}
	expected, index, ok := raftcmdpb.DecodeAttributeCall(j.reads[j.next])
	if !ok || j.coverageIndex == nil {
		return j.invalid("invalid attribute call or coverage index")
	}
	matches, valid := j.coverageIndex.MatchPreparationIndex(index, code, key)
	if !valid {
		return j.invalid("invalid attribute call coverage index")
	}
	if call != expected || !matches {
		return j.diverged("attribute call differs from the declared call")
	}
	j.next++

	return nil
}

func (j *PreparationReadJournal) matchesEntry(entry []byte, code byte, key AttributeKey) (bool, bool) {
	if len(entry) == 2*preparationFingerprintSize {
		return binary.LittleEndian.Uint64(entry) == preparationKeyFingerprint(code, key), true
	}
	index, ok := raftcmdpb.PreparationReadIndex(entry)
	if !ok || j.coverageIndex == nil {
		return false, false
	}

	return j.coverageIndex.MatchPreparationIndex(index, code, key)
}

// VerifyPreparationReadsStrictly checks the recorded sequence and observations.
func VerifyPreparationReadsStrictly(reads [][]byte) *PreparationReadJournal {
	return &PreparationReadJournal{reads: reads, verifying: true}
}

// VerifyPreparationPrefix checks the prefix recorded before a preparation
// failure. A changed call sequence requires a new admission.
func VerifyPreparationPrefix(reads [][]byte) *PreparationReadJournal {
	return &PreparationReadJournal{reads: reads, verifying: true, retryOnDivergence: true}
}

func (j *PreparationReadJournal) Reads() [][]byte {
	return j.reads
}

// AccumulateVerificationTime attaches a proposal-local accumulator to a
// sampled verifier. It measures journal work apart from attribute loading.
func (j *PreparationReadJournal) AccumulateVerificationTime(elapsed *time.Duration) {
	if j != nil {
		j.verifyDuration = elapsed
	}
}

// RemainingReads returns the suffix after the reads already verified.
func (j *PreparationReadJournal) RemainingReads() [][]byte {
	if j == nil {
		return nil
	}

	return j.reads[j.next:]
}

// NextReadIs recognizes an optional prerequisite prefix before a handler's
// observations. A recognized prefix is consumed through the normal cursor.
func (j *PreparationReadJournal) NextReadIs(code byte, key AttributeKey) bool {
	if j != nil && j.verifyDuration != nil {
		started := time.Now()
		defer func() { *j.verifyDuration += time.Since(started) }()
	}

	remaining := j.RemainingReads()
	if len(remaining) == 0 {
		return false
	}
	matches, _ := j.matchesEntry(remaining[0], code, key)

	return matches
}

// VerifyCoveredReads switches to checking current observations through covered
// keys. Call it after consuming any strict prefix. A nil predicate allows
// value changes while keeping the exact recorded sequence for fixed keys.
func (j *PreparationReadJournal) VerifyCoveredReads(isCovered func(byte, AttributeKey) bool) {
	j.allowChangedObservations = true
	j.isCovered = isCovered
	j.coveredStart = j.next
}

// CoveredInputChanged reports whether a covered read observed a different
// value from admission.
func (j *PreparationReadJournal) CoveredInputChanged() bool {
	return j != nil && j.inputChanged
}

// HasCoveredReads reports whether verification consumed any reads after the
// switch to covered verification.
func (j *PreparationReadJournal) HasCoveredReads() bool {
	return j != nil && j.allowChangedObservations && j.next > j.coveredStart
}

type PreparationRead struct {
	journal        *PreparationReadJournal
	fingerprint    uint64
	indexAttribute bool
}

// ReadOptionalAttribute separates a loader-reported miss from a successful
// read. The loader can return a nil value for a present attribute.
func ReadOptionalAttribute[K AttributeKey, V any](key K, load func(K) (V, error)) (value V, found bool, err error) {
	value, err = load(key)
	if errors.Is(err, ErrNotFound) {
		var absent V

		return absent, false, nil
	}

	return value, err == nil, err
}

// AttributeReadInterceptor applies coverage and observes reads by attribute
// code and canonical key. Coverage-only reads use CheckCoverage. Preparation
// reads use a Journal and a projection of the value supplied by their loader.
type AttributeReadInterceptor[T any] struct {
	CheckCoverage func(byte, AttributeKey) error
	Journal       *PreparationReadJournal

	// ValidateBeforeObservation gives the loaded value's prerequisites
	// precedence over the journal. Ordinary reads check the call identity
	// before loading.
	ValidateBeforeObservation func(T) Describable
}

// InterceptAttributeRead keeps coverage and loader failures distinct from
// validation and journal disagreements. It authorizes the key before loading.
func InterceptAttributeRead[T any](
	interceptor AttributeReadInterceptor[T], code byte, key AttributeKey,
	load func() (T, error), project func(T) (value string, present bool),
) (value T, failure Describable, readErr error) {
	if interceptor.CheckCoverage != nil {
		if err := interceptor.CheckCoverage(code, key); err != nil {
			return value, nil, err
		}
	}

	validate := interceptor.ValidateBeforeObservation
	if validate != nil {
		value, readErr = load()
		if readErr != nil {
			return value, nil, readErr
		}
		if failure := validate(value); failure != nil {
			return value, failure, nil
		}
	}

	observation, failure := interceptor.Journal.Begin(code, key)
	if failure != nil {
		return value, failure, nil
	}

	if validate == nil {
		value, readErr = load()
	}
	if readErr != nil || observation.journal == nil {
		return value, nil, readErr
	}

	encoded, present := project(value)

	return value, observation.Observe(encoded, present), nil
}

// ReadPreparationAttribute intercepts a logical observation used to prepare
// an order. Live apply loaders obtain the current value through a covered
// scope, while admission loaders obtain it from their preparation view.
func ReadPreparationAttribute[T any](
	journal *PreparationReadJournal, code byte, key AttributeKey,
	load func() (T, error), project func(T) (value string, present bool),
) (value T, journalErr Describable, readErr error) {
	return InterceptAttributeRead(AttributeReadInterceptor[T]{Journal: journal}, code, key, load, project)
}

// ReadCatalogPresence observes a fixed-key lookup. The live caller may
// accept changed presence because it cannot add any dependent reads.
func ReadCatalogPresence[T comparable](
	journal *PreparationReadJournal, code byte, key AttributeKey, load func() (T, error),
) (T, Describable, error) {
	return ReadPreparationAttribute(journal, code, key, func() (T, error) {
		value, err := load()
		if errors.Is(err, ErrNotFound) {
			var zero T

			return zero, nil
		}

		return value, err
	}, func(value T) (string, bool) {
		var zero T

		return "", value != zero
	})
}

// ReadCoveredAttribute intercepts a live attribute read through the order's
// declared coverage.
func ReadCoveredAttribute[T any](
	checkCoverage func(byte, AttributeKey) error, code byte, key AttributeKey, load func() (T, error),
) (T, error) {
	value, _, err := InterceptAttributeRead(AttributeReadInterceptor[T]{CheckCoverage: checkCoverage}, code, key, load, nil)

	return value, err
}

func (j *PreparationReadJournal) Begin(code byte, key AttributeKey) (PreparationRead, Describable) {
	if j != nil && j.verifyDuration != nil {
		started := time.Now()
		defer func() { *j.verifyDuration += time.Since(started) }()
	}

	if j == nil {
		return PreparationRead{}, nil
	}

	if !j.verifying {
		size := j.previousReads + len(j.reads) + 1
		if size > maxPreparationReadsPerOrder {
			return PreparationRead{}, &ErrExecutionPlanTooLarge{Size: size, Limit: maxPreparationReadsPerOrder, Unit: "reads per order"}
		}
		if j.budget != nil && j.budget.recorded >= maxPreparationReadsPerBatch {
			return PreparationRead{}, &ErrExecutionPlanTooLarge{Size: j.budget.recorded + 1, Limit: maxPreparationReadsPerBatch, Unit: "reads per batch"}
		}
	}

	if !j.verifying {
		return PreparationRead{
			journal:        j,
			fingerprint:    preparationKeyFingerprint(code, key),
			indexAttribute: j.budget != nil && j.budget.IndexAttributes && code != systemPreparationCode,
		}, nil
	}

	if j.next >= len(j.reads) {
		return PreparationRead{}, j.checkDivergentRead(code, key, "unexpected additional read")
	}
	matches, valid := j.matchesEntry(j.reads[j.next], code, key)
	if !valid {
		return PreparationRead{}, j.invalid("invalid entry length or coverage index")
	}
	if !matches {
		return PreparationRead{}, j.checkDivergentRead(code, key, "read differs from the declared call")
	}

	return PreparationRead{journal: j}, nil
}

// A changed input can introduce a new call. A covered call can run
// immediately. A call recorded elsewhere in the journal still reaches the
// coverage gate so an under-declared key is reported there.
func (j *PreparationReadJournal) checkDivergentRead(code byte, key AttributeKey, detail string) Describable {
	if !j.inputChanged {
		return j.diverged(detail)
	}
	if j.isCovered(code, key) {
		return nil
	}
	var fingerprint uint64
	fingerprinted := false
	for _, entry := range j.reads[j.coveredStart:] {
		if len(entry) == 2*preparationFingerprintSize {
			if !fingerprinted {
				fingerprint = preparationKeyFingerprint(code, key)
				fingerprinted = true
			}
			if binary.LittleEndian.Uint64(entry) == fingerprint {
				return nil
			}

			continue
		}
		if matches, _ := j.matchesEntry(entry, code, key); matches {
			return nil
		}
	}

	return ErrStaleInputsResolution
}

func (r PreparationRead) Observe(value string, present bool) Describable {
	return r.observe(value, present, false)
}

// ObserveCurrentValue consumes a fixed, already covered read. Changes to
// this value do not relax verification of subsequent reads.
func (r PreparationRead) ObserveCurrentValue(value string, present bool) Describable {
	return r.observe(value, present, true)
}

func (r PreparationRead) observe(value string, present, currentValue bool) Describable {
	j := r.journal
	if j != nil && j.verifyDuration != nil {
		started := time.Now()
		defer func() { *j.verifyDuration += time.Since(started) }()
	}

	if j == nil {
		return nil
	}

	observation := preparationValueFingerprint(value, present)

	if !j.verifying {
		entry := make([]byte, 2*preparationFingerprintSize)
		binary.LittleEndian.PutUint64(entry, r.fingerprint)
		binary.LittleEndian.PutUint64(entry[preparationFingerprintSize:], observation)
		if r.indexAttribute {
			entry = append(entry, 0)
		}
		j.reads = append(j.reads, entry)
		if j.budget != nil {
			j.budget.recorded++
		}
	} else if binary.LittleEndian.Uint64(j.reads[j.next][len(j.reads[j.next])-preparationFingerprintSize:]) != observation {
		if !currentValue && !j.allowChangedObservations {
			return ErrStaleInputsResolution
		}
		if !currentValue && j.isCovered != nil {
			j.inputChanged = true
		}
	}

	j.next++

	return nil
}

func (j *PreparationReadJournal) Complete() Describable {
	if j != nil && j.verifying && !j.inputChanged && j.next != len(j.reads) {
		return j.diverged("unconsumed reads")
	}

	return nil
}

func (j *PreparationReadJournal) diverged(detail string) Describable {
	if j.retryOnDivergence {
		return ErrStaleInputsResolution
	}

	return j.invalid(detail)
}

func (j *PreparationReadJournal) invalid(detail string) *ErrInvalidExecutionPlan {
	return &ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("preparation journal read %d: %s", j.next, detail)}
}
