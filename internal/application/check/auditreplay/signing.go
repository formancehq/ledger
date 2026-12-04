package auditreplay

import (
	"encoding/binary"
	"errors"
	"fmt"
	"iter"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Private zone in the disposable audit replay DB. No live writer can install
// this index. The parent row exists even for a root, whose value is empty.
const signingScratchZone = 0xf0

type signingIndex struct {
	scratch       dal.OrderedReader
	nextCascadeID uint64
}

func signingParentKey(id string) []byte {
	return append([]byte{signingScratchZone, 0}, id...)
}

func signingChildrenPrefix(id string) []byte {
	key := binary.AppendUvarint([]byte{signingScratchZone, 1}, uint64(len(id)))

	return append(key, id...)
}

func (s signingIndex) parent(id string) (_ string, _ bool, retErr error) {
	data, closer, err := s.scratch.Get(signingParentKey(id))
	if errors.Is(err, pebble.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("reading parent of %q: %w", id, err)
	}
	defer func() { retErr = errors.Join(retErr, closer.Close()) }()

	return string(data), true, nil
}

func (s signingIndex) HasKey(id string) (bool, error) {
	_, exists, err := s.parent(id)

	return exists, err
}

func (s signingIndex) Children(parent string, visit func(string)) (retErr error) {
	prefix := signingChildrenPrefix(parent)
	rows, err := s.scratch.OpenScan(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return fmt.Errorf("opening children of %q: %w", parent, err)
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()

	for valid := rows.First(); valid; valid = rows.Next() {
		visit(string(rows.Key()[len(prefix):]))
	}

	return rows.Error()
}

func (s signingIndex) Stage(batch *dal.WriteSession, updates iter.Seq[state.AuditReplaySigningUpdate]) error {
	// Only explicit registrations can introduce a new edge. A cascade can
	// remove arbitrarily many keys, but removals never enlarge this map.
	// An update after a removal may delete the old committed edge again.
	stagedParents := make(map[string]string)
	for u := range updates {
		id := u.KeyID
		previous, found := stagedParents[id]
		if !found {
			var err error
			previous, _, err = s.parent(id)
			if err != nil {
				return err
			}
		}
		if previous != "" {
			if err := batch.DeleteKey(append(signingChildrenPrefix(previous), id...)); err != nil {
				return fmt.Errorf("deleting prior edge for %q: %w", id, err)
			}
		}
		delete(stagedParents, id)
		if u.Remove {
			if err := batch.DeleteKey(signingParentKey(id)); err != nil {
				return fmt.Errorf("deleting signing index entry %q: %w", id, err)
			}

			continue
		}
		if err := batch.SetBytes(signingParentKey(id), []byte(u.ParentKeyID)); err != nil {
			return fmt.Errorf("writing signing index entry %q: %w", id, err)
		}
		if u.ParentKeyID != "" {
			if err := batch.SetBytes(append(signingChildrenPrefix(u.ParentKeyID), id...), nil); err != nil {
				return fmt.Errorf("writing signing edge for %q: %w", id, err)
			}
			stagedParents[id] = u.ParentKeyID
		}
	}

	return nil
}
