package domain

import (
	"bytes"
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

// PreparationReadBudget bounds recording across all scripted orders in an
// admission batch. One entry costs 34 bytes on the wire, including framing.
type PreparationReadBudget struct {
	recorded int
}

func (b *PreparationReadBudget) NewJournal() PreparationReadJournal {
	return PreparationReadJournal{budget: b}
}

// PreparationReadJournal records or verifies an order's logical preparation
// reads. It compares call identity before lookup and records or checks the
// observation before returning it to the caller. Only VM execution can follow
// changed observations. Lookups always use the caller's covered scope.
// The zero value records reads and a nil journal disables verification.
type PreparationReadJournal struct {
	reads      [][]byte
	next       int
	verifying  bool
	replanning bool
	budget     *PreparationReadBudget

	executing      bool
	executionStart int
	inputChanged   bool
	isCovered      func(byte, AttributeKey) bool
}

func VerifyPreparationReads(reads [][]byte) *PreparationReadJournal {
	return &PreparationReadJournal{reads: reads, verifying: true}
}

// ReplanPreparationReads verifies the prefix of a failed preparation. A
// changed call sequence in that path requires a new admission.
func ReplanPreparationReads(reads [][]byte) *PreparationReadJournal {
	return &PreparationReadJournal{reads: reads, verifying: true, replanning: true}
}

func (j *PreparationReadJournal) Reads() [][]byte {
	return j.reads
}

// VerifyExecution starts the phase that can follow changed observations
// through covered keys. Call it after strict reads such as library selectors.
func (j *PreparationReadJournal) VerifyExecution(isCovered func(byte, AttributeKey) bool) {
	j.executing = true
	j.isCovered = isCovered
	j.executionStart = j.next
}

// ExecutionInputChanged reports whether the VM observed a different value
// from admission. It may now produce effects outside the original coverage.
func (j *PreparationReadJournal) ExecutionInputChanged() bool {
	return j != nil && j.inputChanged
}

// HasExecutionReads distinguishes an observed VM trace from a static script
// or a trace containing only its library selector.
func (j *PreparationReadJournal) HasExecutionReads() bool {
	return j != nil && j.next > j.executionStart
}

type PreparationRead struct {
	journal     *PreparationReadJournal
	fingerprint []byte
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
	for _, entry := range j.reads[j.executionStart:] {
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
		if !j.executing {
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
	if j.replanning {
		return ErrStaleInputsResolution
	}

	return j.invalid(detail)
}

func (j *PreparationReadJournal) invalid(detail string) *ErrInvalidExecutionPlan {
	return &ErrInvalidExecutionPlan{Reason_: fmt.Sprintf("preparation journal read %d: %s", j.next, detail)}
}
