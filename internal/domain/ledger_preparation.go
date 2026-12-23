package domain

import (
	"github.com/formancehq/ledger/v3/internal/domain/attrcode"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// LedgerPrerequisite projects the state that gates dispatch for a ledger.
type LedgerPrerequisite struct {
	Present bool
	Deleted bool
	Mode    commonpb.LedgerMode
}

func LedgerPrerequisiteFrom(info commonpb.LedgerInfoReader) LedgerPrerequisite {
	if info == nil {
		return LedgerPrerequisite{}
	}

	return LedgerPrerequisite{Present: true, Deleted: info.GetDeletedAt() != nil, Mode: info.GetMode()}
}

func (l LedgerPrerequisite) Observe(journal *PreparationReadJournal, name string) Describable {
	if journal == nil {
		return nil
	}

	read, failure := journal.Begin(attrcode.Ledger, LedgerKey{Name: name})
	if failure != nil {
		return failure
	}
	value := l.Mode.String()
	if l.Deleted {
		value = "deleted"
	}

	return read.ObserveCurrentValue(value, l.Present)
}

func ObserveBoundaryPresence(journal *PreparationReadJournal, name string, present bool) Describable {
	read, failure := journal.Begin(attrcode.Boundary, LedgerKey{Name: name})
	if failure != nil {
		return failure
	}

	return read.ObserveCurrentValue("", present)
}
