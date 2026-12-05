package auditreplay

import (
	"errors"
	"iter"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// auditReplayTransactionField identifies a field of one version of a transaction.
// Mirroring can replace a transaction at the same numeric ID.
type auditReplayTransactionField struct {
	Transaction  domain.TransactionKey
	CreatedByLog uint64
	Name         string
}

type auditReplayTransactionMetadata interface {
	processing.AuditTransactionMetadataView
	StageTransactionFields(*dal.WriteSession, iter.Seq[string], iter.Seq2[auditReplayTransactionField, bool]) error
}

type auditReplayTransactionFields struct {
	backend auditReplayTransactionMetadata
	changes map[auditReplayTransactionField]bool
	purges  map[string]struct{}
	err     error
}

func (s *auditReplayScope) AuditTransactionMetadata() processing.AuditTransactionMetadataView {
	if s.txFields.backend == nil {
		return nil
	}

	return &s.txFields
}

func (f *auditReplayTransactionFields) HasTransactionMetadata(tx domain.TransactionKey, createdByLog uint64, field string) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	if present, changed := f.changes[auditReplayTransactionField{tx, createdByLog, field}]; changed {
		return present, nil
	}
	if _, purged := f.purges[tx.LedgerName]; purged {
		return false, nil
	}

	return f.backend.HasTransactionMetadata(tx, createdByLog, field)
}

func (s *auditReplayScope) absorbTransactionFields(log *commonpb.Log) {
	f := &s.txFields
	if f.backend == nil || f.err != nil {
		return
	}
	if deleted := log.GetPayload().GetDeleteLedger(); deleted != nil {
		f.purge(deleted.GetName())

		return
	}
	apply := log.GetPayload().GetApply()
	data := apply.GetLog().GetData()
	ledger := apply.GetLedgerName()
	switch {
	case data.GetCreatedTransaction() != nil:
		f.recordCreation(ledger, log.GetSequence(), data.GetCreatedTransaction().GetTransaction())
	case data.GetRevertedTransaction() != nil:
		f.recordCreation(ledger, log.GetSequence(), data.GetRevertedTransaction().GetRevertTransaction())
	case data.GetSavedMetadata() != nil:
		save := data.GetSavedMetadata()
		target, ok := save.GetTarget().GetTarget().(*commonpb.Target_TransactionId)
		if !ok || len(save.GetMetadata()) == 0 {
			return
		}
		tx := domain.TransactionKey{LedgerName: ledger, ID: target.TransactionId}
		if createdBy, found := s.transactionFieldOwner(tx); found {
			for name := range save.GetMetadata() {
				f.record(auditReplayTransactionField{tx, createdBy, name}, true)
			}
		}
	case data.GetDeletedMetadata() != nil:
		del := data.GetDeletedMetadata()
		target, ok := del.GetTarget().GetTarget().(*commonpb.Target_TransactionId)
		if !ok {
			return
		}
		tx := domain.TransactionKey{LedgerName: ledger, ID: target.TransactionId}
		if createdBy, found := s.transactionFieldOwner(tx); found {
			f.record(auditReplayTransactionField{tx, createdBy, del.GetKey()}, false)
		}
	}
}

// A mirror metadata log can target an absent transaction. It still emits
// a log but the live FSM writes no transaction state for that target.
func (s *auditReplayScope) transactionFieldOwner(key domain.TransactionKey) (uint64, bool) {
	state, err := s.TransactionStates().Get(key)
	if err != nil {
		if !errors.Is(err, domain.ErrNotFound) {
			s.txFields.err = err
		}

		return 0, false
	}
	if state == nil {
		return 0, false
	}

	return state.GetCreatedByLog(), true
}

func (f *auditReplayTransactionFields) recordCreation(ledger string, seq uint64, tx *commonpb.Transaction) {
	for name := range tx.GetMetadata() {
		f.record(auditReplayTransactionField{domain.TransactionKey{LedgerName: ledger, ID: tx.GetId()}, seq, name}, true)
	}
}

func (f *auditReplayTransactionFields) record(field auditReplayTransactionField, present bool) {
	if f.changes == nil {
		f.changes = make(map[auditReplayTransactionField]bool)
	}
	f.changes[field] = present
}

func (f *auditReplayTransactionFields) purge(ledger string) {
	if f.purges == nil {
		f.purges = make(map[string]struct{})
	}
	f.purges[ledger] = struct{}{}
	for field := range f.changes {
		if field.Transaction.LedgerName == ledger {
			delete(f.changes, field)
		}
	}
}

func (f *auditReplayTransactionFields) stage(batch *dal.WriteSession) error {
	if len(f.changes) == 0 && len(f.purges) == 0 {
		return nil
	}

	return f.backend.StageTransactionFields(batch, func(yield func(string) bool) {
		for ledger := range f.purges {
			if !yield(ledger) {
				return
			}
		}
	}, func(yield func(auditReplayTransactionField, bool) bool) {
		for field, present := range f.changes {
			if !yield(field, present) {
				return
			}
		}
	})
}

type transactionStateAccessor = processing.Accessor[domain.TransactionKey, *commonpb.TransactionState, commonpb.TransactionStateReader]

func (s *auditReplayScope) TransactionStates() transactionStateAccessor {
	base := s.WriteSet.TransactionStates()
	if s.txFields.backend == nil {
		return base
	}

	return transactionHeaderAccessor{base}
}

type transactionHeaderAccessor struct{ transactionStateAccessor }

func (a transactionHeaderAccessor) Put(key domain.TransactionKey, value *commonpb.TransactionState) {
	if len(value.GetMetadata()) == 0 {
		a.transactionStateAccessor.Put(key, value)

		return
	}
	// The accepted log carries metadata into the field index after the order
	// succeeds. Keep the header and postings separate from that aggregate.
	a.transactionStateAccessor.Put(key, auditReplayTransactionHeader(value))
}

// auditReplayTransactionHeader excludes metadata stored separately in scratch.
func auditReplayTransactionHeader(state *commonpb.TransactionState) *commonpb.TransactionState {
	header := &commonpb.TransactionState{
		CreatedByLog: state.GetCreatedByLog(), Timestamp: state.GetTimestamp(),
		Postings: state.GetPostings(), RevertedByTransaction: state.GetRevertedByTransaction(),
		RevertedAt: state.GetRevertedAt(), RevertsTransaction: state.GetRevertsTransaction(),
	}
	header.ProtoReflect().SetUnknown(state.ProtoReflect().GetUnknown())

	return header
}
