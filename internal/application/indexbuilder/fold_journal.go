package indexbuilder

import (
	"slices"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type foldJournalState byte

const (
	foldJournalOpen foldJournalState = iota
	foldJournalCommitted
	foldJournalAborted
)

// foldJournal owns only one fold's provisional history and lazy undo actions.
// The builder retains committed state and all unrelated worker lifecycles.
type foldJournal struct {
	history map[string]ledgerHistoryMutation
	undo    []func()
	state   foldJournalState
}

func newFoldJournal() foldJournal {
	return foldJournal{history: make(map[string]ledgerHistoryMutation)}
}

func (j *foldJournal) isOpen() bool {
	switch j.state {
	case foldJournalOpen:
		return true
	case foldJournalCommitted, foldJournalAborted:
		return false
	default:
		panic("invariant: invalid index fold journal state")
	}
}

func (j *foldJournal) requireOpen() {
	if !j.isOpen() {
		panic("invariant: index fold journal already completed")
	}
}

func (j *foldJournal) lookupHistory(ledger string) (ledgerHistoryMutation, bool) {
	mutation, ok := j.history[ledger]

	return mutation, ok
}

func (j *foldJournal) stageHistory(ledger string, mutation ledgerHistoryMutation) {
	j.requireOpen()
	j.history[ledger] = mutation
}

func (j *foldJournal) recordUndo(undo func()) {
	j.requireOpen()
	j.undo = append(j.undo, undo)
}

func (j *foldJournal) commitHistory(committed map[string]ledgerHistoryState) {
	j.requireOpen()
	for ledger, mutation := range j.history {
		if mutation.deleted {
			delete(committed, ledger)

			continue
		}
		committed[ledger] = mutation.state
	}
	j.state = foldJournalCommitted
	j.undo = nil
	j.history = nil
}

func (j *foldJournal) abort() {
	if !j.isOpen() {
		return // Deferred cleanup after commit or an earlier abort is intentional.
	}
	// Undo may call builder helpers; those must not register fresh undo actions.
	j.state = foldJournalAborted
	for _, undo := range slices.Backward(j.undo) {
		undo()
	}
	j.undo = nil
	j.history = nil
}

// foldSession binds a journal to the builder's shared WriteBatch. Its commit
// orders the existing batch commit and GC epochs before history publication.
// close aborts an unfinished fold; it never undoes a committed fold.
type foldSession struct {
	builder *Builder
	batch   *dal.WriteSession
	journal foldJournal
}

func (f *foldSession) commit() error {
	f.journal.requireOpen()
	b := f.builder
	if b.fold != f || b.wb.Batch() != f.batch {
		panic("invariant: index fold lost its bound batch")
	}
	if err := b.flushWriteBatch(); err != nil {
		return err
	}
	if b.ledgerHistory == nil {
		b.ledgerHistory = make(map[string]ledgerHistoryState)
	}
	f.journal.commitHistory(b.ledgerHistory)
	b.fold = nil
	b.wb.Reset()

	return nil
}

func (f *foldSession) close() {
	if !f.journal.isOpen() {
		return // Successful commit and repeated cleanup are terminal.
	}
	b := f.builder
	if b.fold != f {
		panic("invariant: index fold lost its active session")
	}
	if batch := b.wb.Batch(); batch != nil {
		if batch != f.batch {
			panic("invariant: index fold lost its bound batch")
		}
		_ = batch.Cancel() // Best-effort cleanup; the caller may already have canceled it.
	}
	f.journal.abort()
	b.fold = nil
	b.wb.Reset()
}
