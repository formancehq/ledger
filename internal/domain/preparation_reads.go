package domain

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
)

// AttributeKey appends a canonical key for coverage and preparation fingerprints.
type AttributeKey interface {
	AppendBytes(dst []byte) []byte
}

const (
	preparationFingerprintSize  = 16
	maxPreparationReadsPerOrder = 16 << 10
	maxPreparationReadsPerBatch = 512 << 10
)

// These domain tags are part of the persisted fingerprint format.
const (
	preparationReadKeyTag   byte = 0x01
	preparationReadValueTag byte = 0x02
	preparationOutputKeyTag byte = 0x03
)

// PreparedExecutionOutputs is the sorted set of fingerprints for predicted outputs.
// It identifies an omitted declaration without granting access to the key.
type PreparedExecutionOutputs [][]byte

func (outputs PreparedExecutionOutputs) IsCanonical() bool {
	for i, fingerprint := range outputs {
		if len(fingerprint) != preparationFingerprintSize || (i > 0 && bytes.Compare(outputs[i-1], fingerprint) >= 0) {
			return false
		}
	}

	return true
}

func (outputs PreparedExecutionOutputs) Contains(code byte, key AttributeKey) bool {
	_, found := slices.BinarySearchFunc(outputs, PreparationOutputFingerprint(code, key), bytes.Compare)

	return found
}

// PreparationOutputFingerprint binds an output's attribute code and canonical key.
func PreparationOutputFingerprint(code byte, key AttributeKey) []byte {
	return preparationKeyFingerprint(preparationOutputKeyTag, code, key)[:preparationFingerprintSize]
}

func preparationKeyFingerprint(tag, code byte, key AttributeKey) []byte {
	hash := NewObservationHasher()
	hash.WriteRaw([]byte{tag, code})
	hash.WriteField(key.AppendBytes(nil))

	return hash.Sum()
}

// PreparationReadBudget bounds recording across all participating orders in an
// admission batch. One entry costs 34 bytes on the wire, including framing.
type PreparationReadBudget struct {
	recorded int
}

func (b *PreparationReadBudget) NewJournal() PreparationReadJournal {
	return PreparationReadJournal{budget: b}
}

// PreparationReadJournal records or verifies an order's logical preparation
// reads. It compares call identity before lookup and records or checks the
// observation before returning it to the caller. Covered verification allows
// changed observations. Lookups always use the caller's covered scope.
// The zero value records reads and a nil journal disables verification.
type PreparationReadJournal struct {
	reads             [][]byte
	next              int
	verifying         bool
	retryOnDivergence bool
	budget            *PreparationReadBudget

	allowChangedObservations bool
	coveredStart             int
	inputChanged             bool
	isCovered                func(byte, AttributeKey) bool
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

// VerifyCoveredReads switches to checking current observations through covered
// keys. Call it after consuming any strict prefix.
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
	journal     *PreparationReadJournal
	fingerprint []byte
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

// ReadPreparationAttribute records or verifies an attribute read. The loader
// supplies the local read path, and the projection selects the observed value
// and its presence. Read failures stay distinct from journal disagreements.
func ReadPreparationAttribute[T any](
	journal *PreparationReadJournal, code byte, key AttributeKey,
	load func() (T, error), project func(T) (value string, present bool),
) (value T, journalErr Describable, readErr error) {
	observation, failure := journal.Begin(code, key)
	if failure != nil {
		return value, failure, nil
	}

	value, readErr = load()
	if readErr != nil || observation.journal == nil {
		return value, nil, readErr
	}

	encoded, present := project(value)

	return value, observation.Observe(encoded, present), nil
}

// ObserveAttribute records or verifies an already loaded attribute. This lets
// the caller give independent business checks precedence over verification.
func (j *PreparationReadJournal) ObserveAttribute(code byte, key AttributeKey, value string, present bool) Describable {
	read, failure := j.Begin(code, key)
	if failure != nil {
		return failure
	}

	return read.Observe(value, present)
}

func (j *PreparationReadJournal) Begin(code byte, key AttributeKey) (PreparationRead, Describable) {
	if j == nil {
		return PreparationRead{}, nil
	}

	if !j.verifying {
		if len(j.reads) >= maxPreparationReadsPerOrder {
			return PreparationRead{}, &ErrExecutionPlanTooLarge{Size: len(j.reads) + 1, Limit: maxPreparationReadsPerOrder, Unit: "reads per order"}
		}
		if j.budget != nil && j.budget.recorded >= maxPreparationReadsPerBatch {
			return PreparationRead{}, &ErrExecutionPlanTooLarge{Size: j.budget.recorded + 1, Limit: maxPreparationReadsPerBatch, Unit: "reads per batch"}
		}
	}

	fingerprint := preparationKeyFingerprint(preparationReadKeyTag, code, key)

	if j.verifying {
		if j.next >= len(j.reads) {
			return PreparationRead{}, j.checkDivergentRead(code, key, fingerprint, "unexpected additional read")
		}
		entry := j.reads[j.next]
		if len(entry) != 2*preparationFingerprintSize {
			return PreparationRead{}, j.invalid("invalid entry length")
		}
		if !bytes.Equal(entry[:preparationFingerprintSize], fingerprint[:preparationFingerprintSize]) {
			return PreparationRead{}, j.checkDivergentRead(code, key, fingerprint, "read differs from the declared call")
		}
	}

	return PreparationRead{journal: j, fingerprint: fingerprint}, nil
}

// A changed input can introduce a new call. A covered call can run
// immediately. A call recorded elsewhere in the journal still reaches the
// coverage gate so an under-declared key is reported there.
func (j *PreparationReadJournal) checkDivergentRead(code byte, key AttributeKey, fingerprint []byte, detail string) Describable {
	if !j.inputChanged {
		return j.diverged(detail)
	}
	if j.isCovered(code, key) {
		return nil
	}
	for _, entry := range j.reads[j.coveredStart:] {
		if len(entry) != 2*preparationFingerprintSize {
			continue
		}
		if bytes.Equal(entry[:preparationFingerprintSize], fingerprint[:preparationFingerprintSize]) {
			return nil
		}
	}

	return ErrStaleInputsResolution
}

func (r PreparationRead) Observe(value string, present bool) Describable {
	j := r.journal
	if j == nil {
		return nil
	}

	hash := NewObservationHasher()
	hash.WriteRaw([]byte{preparationReadValueTag})
	if present {
		hash.WriteStringField(value)
	}
	observation := hash.Sum()

	if !j.verifying {
		copy(r.fingerprint[preparationFingerprintSize:], observation[:preparationFingerprintSize])
		j.reads = append(j.reads, r.fingerprint)
		if j.budget != nil {
			j.budget.recorded++
		}
	} else if !bytes.Equal(j.reads[j.next][preparationFingerprintSize:], observation[:preparationFingerprintSize]) {
		if !j.allowChangedObservations {
			return ErrStaleInputsResolution
		}
		j.inputChanged = true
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
