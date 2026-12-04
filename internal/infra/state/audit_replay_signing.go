package state

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AuditReplaySigningUpdate is one canonical replay mutation in proposal order.
type AuditReplaySigningUpdate struct {
	KeyID, ParentKeyID string
	Remove             bool
}

// AuditReplaySigningIndex supplies the committed signing graph to an isolated
// replayer. Children must visit committed children in ascending key-ID order.
// Stage must use the supplied scratch batch. No operation may read the store
// under verification.
type AuditReplaySigningIndex interface {
	HasKey(id string) (bool, error)
	Children(parent string, visit func(string)) error
	Stage(batch *dal.WriteSession, updates iter.Seq[AuditReplaySigningUpdate]) error
}

// AuditReplaySigningCascades stores traversal order outside the log protobuf.
// The caller commits the sequence mapping in the same batch as the log.
type AuditReplaySigningCascades interface {
	NewCascade(open func() *dal.WriteSession) (AuditReplaySigningCascade, error)
	VisitCascade(ctx context.Context, reader dal.OrderedReader, sequence uint64, visit func(string)) (bool, error)
}

type AuditReplaySigningCascade interface {
	// Add enqueues an ID only on its first visit. The root is position zero.
	Add(id string) error
	At(position uint64) (id string, found bool, err error)
	Position(id string) (position uint64, found bool, err error)
	Stage(batch *dal.WriteSession, sequence uint64) error
	Prune(batch *dal.WriteSession) error
	Discard() error
}

func (s *auditReplayScope) ReplaySigningCascade(root string) (bool, error) {
	if s.signingCascades == nil {
		return false, nil
	}
	queue, err := s.signingCascades.NewCascade(s.openScratchWrite)
	if err != nil {
		return true, err
	}
	s.signingJournal = append(s.signingJournal, replaySigningEvent{queue: queue})
	if err := queue.Add(root); err != nil {
		return true, err
	}
	for pos := uint64(0); ; pos++ {
		parent, found, err := queue.At(pos)
		if err != nil {
			return true, err
		}
		if !found {
			break
		}
		s.VisitSigningKeyChildren(parent, func(child string) {
			if err == nil {
				err = queue.Add(child)
			}
		})
		if err = errors.Join(err, s.signingReadErr); err != nil {
			return true, err
		}
	}
	// Absorb publishes this queue to subsequent orders. During traversal the
	// graph still reflects only the preceding orders.
	return true, nil
}

type replaySigningEvent struct {
	queue    AuditReplaySigningCascade
	sequence uint64
	update   signingKeyUpdate // used for explicit orders only
}

func (s *auditReplayScope) Absorb(order *raftcmdpb.Order, log *commonpb.Log) {
	s.WriteSet.Absorb(order, log)
	s.absorbAccountTypes(log)
	s.absorbMetadataFields(log)
	s.absorbTransactionFields(log)
	if n := len(s.signingJournal); n != 0 {
		event := &s.signingJournal[n-1]
		if event.queue != nil && event.sequence == 0 && log.GetPayload().GetRevokeSigningKey() != nil {
			event.sequence = log.GetSequence()
		}
	}
}

func (s *auditReplayScope) stageSigningCascades(batch *dal.WriteSession) error {
	for _, cascade := range s.signingJournal {
		if cascade.queue == nil {
			continue
		}
		if cascade.sequence == 0 {
			return errors.New("signing cascade did not produce an audit replay log sequence")
		}
		if err := cascade.queue.Stage(batch, cascade.sequence); err != nil {
			return fmt.Errorf("staging descendants for log %d: %w", cascade.sequence, err)
		}
	}

	return nil
}

func (s *auditReplayScope) discardSigningCascades() error {
	var err error
	for _, cascade := range s.signingJournal {
		if cascade.queue != nil {
			err = errors.Join(err, cascade.queue.Discard())
		}
	}

	return err
}

func (s *auditReplayScope) AddSigningKey(id string, publicKey []byte, parent string) {
	if s.signingCascades == nil {
		s.WriteSet.AddSigningKey(id, publicKey, parent)

		return
	}
	s.signingJournal = append(s.signingJournal, replaySigningEvent{update: signingKeyUpdate{
		keyID: id, publicKey: publicKey, parentKeyID: parent,
	}})
}

func (s *auditReplayScope) RemoveSigningKey(id string) {
	if s.signingCascades == nil {
		s.WriteSet.RemoveSigningKey(id)

		return
	}
	s.signingJournal = append(s.signingJournal, replaySigningEvent{update: signingKeyUpdate{keyID: id, remove: true}})
}

type signingTouch struct {
	order int
	pos   uint64
}

// signingOverlay folds all touches in order. A removal followed by a
// registration changes the final edge but preserves its first-touch order.
func (s *auditReplayScope) signingOverlay(id string) (state signingKeyUpdate, first signingTouch, touched bool) {
	for i, event := range s.signingJournal {
		var update signingKeyUpdate
		var pos uint64
		switch {
		case event.queue == nil && event.update.keyID == id:
			update = event.update
		case event.queue != nil && event.sequence != 0:
			var found bool
			pos, found, s.signingReadErr = event.queue.Position(id)
			if s.signingReadErr != nil {
				return state, first, touched
			}
			if !found {
				continue
			}
			update = signingKeyUpdate{keyID: id, remove: true}
		default:
			continue
		}
		if !touched {
			first = signingTouch{order: i, pos: pos}
			touched = true
		}
		state = update
	}

	return state, first, touched
}

func (s *auditReplayScope) HasSigningKey(id string) bool {
	if s.signingIndex == nil {
		return s.WriteSet.HasSigningKey(id)
	}
	if s.signingReadErr != nil {
		return false
	}
	if s.signingCascades != nil {
		state, _, touched := s.signingOverlay(id)
		if s.signingReadErr != nil || touched {
			return s.signingReadErr == nil && !state.remove
		}
	} else if exists, staged := s.stagedSigningKey(id); staged {
		return exists
	}
	exists, err := s.signingIndex.HasKey(id)
	if err != nil {
		s.signingReadErr = err

		return false
	}

	return exists
}

func (s *auditReplayScope) GetSigningKeyChildren(parent string) []string {
	var children []string
	s.VisitSigningKeyChildren(parent, func(child string) {
		children = append(children, child)
	})
	if s.signingReadErr != nil {
		return nil
	}

	return children
}

func (s *auditReplayScope) VisitSigningKeyChildren(parent string, visit func(string)) {
	if s.signingIndex == nil {
		for _, child := range s.WriteSet.GetSigningKeyChildren(parent) {
			visit(child)
		}

		return
	}
	if s.signingReadErr != nil {
		return
	}
	if s.signingCascades != nil {
		s.visitJournalChildren(parent, visit)

		return
	}

	s.visitSigningKeyChildren(parent, func(visit func(string)) bool {
		s.signingReadErr = s.signingIndex.Children(parent, visit)

		return s.signingReadErr == nil
	}, visit)
}

func (s *auditReplayScope) visitJournalChildren(parent string, visit func(string)) {
	err := s.signingIndex.Children(parent, func(child string) {
		if s.signingReadErr != nil {
			return
		}
		_, _, touched := s.signingOverlay(child)
		if s.signingReadErr == nil && !touched {
			visit(child)
		}
	})
	s.signingReadErr = errors.Join(s.signingReadErr, err)
	if s.signingReadErr != nil {
		return
	}

	// Only explicit orders can add a child. The number of candidates is
	// bounded by the input proposal, even after a large cascade.
	type candidate struct {
		id    string
		first signingTouch
	}
	var children []candidate
	seen := make(map[string]struct{})
	for _, event := range s.signingJournal {
		if event.queue != nil || event.update.remove {
			continue
		}
		id := event.update.keyID
		if _, done := seen[id]; done {
			continue
		}
		seen[id] = struct{}{}
		state, first, _ := s.signingOverlay(id)
		if s.signingReadErr != nil {
			return
		}
		if !state.remove && state.parentKeyID == parent {
			children = append(children, candidate{id, first})
		}
	}
	slices.SortFunc(children, func(a, b candidate) int {
		if c := cmp.Compare(a.first.order, b.first.order); c != 0 {
			return c
		}

		return cmp.Compare(a.first.pos, b.first.pos)
	})
	for _, child := range children {
		visit(child.id)
	}
}

func (b *WriteSet) auditReplaySigningUpdates(visit func(AuditReplaySigningUpdate) bool) {
	for _, u := range b.pendingSigningKeyUpdates {
		if !visit(AuditReplaySigningUpdate{KeyID: u.keyID, ParentKeyID: u.parentKeyID, Remove: u.remove}) {
			return
		}
	}
}

const signingReplayBatchSize = 256

// commitSigningJournal applies the accepted signing changes in bounded
// batches. The caller must invalidate the entire disposable replayer if any
// chunk fails: a prefix of graph changes may already be visible in scratch.
func (s *auditReplayScope) commitSigningJournal() error {
	if len(s.signingJournal) == 0 {
		return nil
	}

	cascades := make([]AuditReplaySigningCascade, 0)
	chunk := make([]signingKeyUpdate, 0, signingReplayBatchSize)
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		if err := s.commitSigningChunk(chunk); err != nil {
			return err
		}
		clear(chunk)
		chunk = chunk[:0]

		return nil
	}
	add := func(update signingKeyUpdate) error {
		chunk = append(chunk, update)
		if len(chunk) == signingReplayBatchSize {
			return flush()
		}

		return nil
	}

	for _, event := range s.signingJournal {
		if event.queue == nil {
			if err := add(event.update); err != nil {
				return err
			}

			continue
		}
		cascades = append(cascades, event.queue)
		for pos := uint64(0); ; pos++ {
			id, found, err := event.queue.At(pos)
			if err != nil {
				return err
			}
			if !found {
				break
			}
			if err := add(signingKeyUpdate{keyID: id, remove: true}); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	if len(cascades) == 0 {
		return nil
	}

	return s.pruneSigningCascades(cascades)
}

func (s *auditReplayScope) pruneSigningCascades(cascades []AuditReplaySigningCascade) (retErr error) {
	batch := s.openScratchWrite()
	defer func() { retErr = errors.Join(retErr, batch.Cancel()) }()
	for _, cascade := range cascades {
		if err := cascade.Prune(batch); err != nil {
			return err
		}
	}

	return batch.Commit()
}

func (s *auditReplayScope) commitSigningChunk(chunk []signingKeyUpdate) (retErr error) {
	batch := s.openScratchWrite()
	defer func() { retErr = errors.Join(retErr, batch.Cancel()) }()
	if err := s.signingIndex.Stage(batch, func(yield func(AuditReplaySigningUpdate) bool) {
		for _, update := range chunk {
			if !yield(AuditReplaySigningUpdate{KeyID: update.keyID, ParentKeyID: update.parentKeyID, Remove: update.remove}) {
				return
			}
		}
	}); err != nil {
		return fmt.Errorf("staging audit replay signing index: %w", err)
	}
	for _, update := range chunk {
		if update.remove {
			if err := DeleteSigningKey(batch, update.keyID); err != nil {
				return err
			}
		} else if err := SaveSigningKey(batch, update.keyID, update.publicKey, update.parentKeyID); err != nil {
			return err
		}
	}

	return batch.Commit()
}
