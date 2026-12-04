package check

import (
	"context"
	"encoding/binary"
	"errors"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	replayPrefixPostCommit = 'h'
	postCommitInlineLimit  = 256
	postCommitStored       = 0
	postCommitSeen         = 1
)

type postCommitTuple struct{ account, asset, color string }

type postCommitVolumeIndex struct {
	replay *replayStore
	stored map[postCommitTuple]*commonpb.Volumes
	seen   map[postCommitTuple]struct{}
}

func newPostCommitVolumeIndex(replay *replayStore, tx *commonpb.Transaction) postCommitVolumeIndex {
	// For large derived transactions retain only one index row in memory.
	// Keep the ordinary path free of scratch writes.
	if len(tx.GetPostings()) > postCommitInlineLimit/2 {
		return postCommitVolumeIndex{replay: replay}
	}
	total := 0
	for _, account := range tx.GetPostCommitVolumes().GetVolumesByAccount() {
		if len(account.GetVolumes()) > postCommitInlineLimit-total {
			return postCommitVolumeIndex{replay: replay}
		}
		total += len(account.GetVolumes())
	}

	return postCommitVolumeIndex{
		stored: make(map[postCommitTuple]*commonpb.Volumes, total),
		seen:   make(map[postCommitTuple]struct{}),
	}
}

func (k postCommitTuple) key(source byte) []byte {
	key := []byte{replayPrefixPostCommit, source}
	for _, field := range [...]string{k.account, k.asset, k.color} {
		key = binary.AppendUvarint(key, uint64(len(field)))
		key = append(key, field...)
	}

	return key
}

func (s postCommitVolumeIndex) putStored(key postCommitTuple, volumes *commonpb.Volumes) (bool, error) {
	if s.stored != nil {
		if _, exists := s.stored[key]; exists {
			return true, nil
		}
		s.stored[key] = volumes

		return false, nil
	}
	raw := key.key(postCommitStored)
	dup, err := s.present(raw)
	if err != nil || dup {
		return dup, err
	}

	// A present tuple may carry no volumes, which is not an absent tuple.
	encoded := []byte{0}
	if volumes != nil {
		data, err := volumes.MarshalVT()
		if err != nil {
			return false, err
		}
		encoded = append([]byte{1}, data...)
	}

	return false, s.replay.db.Set(raw, encoded)
}

func (s postCommitVolumeIndex) markSeen(key postCommitTuple) (bool, error) {
	if s.seen != nil {
		_, seen := s.seen[key]
		s.seen[key] = struct{}{}

		return seen, nil
	}
	raw := key.key(postCommitSeen)
	seen, err := s.present(raw)
	if err != nil || seen {
		return seen, err
	}

	return false, s.replay.db.Set(raw, nil)
}

func (s postCommitVolumeIndex) present(key []byte) (bool, error) {
	return s.replay.db.Has(key)
}

// A consumed stored tuple cannot become an unexpected row during the
// final pass, even when its amounts fail validation.
func (s postCommitVolumeIndex) consume(key postCommitTuple) (*commonpb.Volumes, bool, error) {
	if s.stored != nil {
		v, exists := s.stored[key]
		delete(s.stored, key)

		return v, exists, nil
	}
	raw := key.key(postCommitStored)
	data, found, err := s.replay.db.Get(raw)
	if err != nil || !found {
		return nil, false, err
	}

	var volumes *commonpb.Volumes
	switch {
	case len(data) == 1 && data[0] == 0:
	case len(data) >= 1 && data[0] == 1:
		volumes = &commonpb.Volumes{}
		if err := volumes.UnmarshalVT(data[1:]); err != nil {
			return nil, false, err
		}
	default:
		return nil, false, errors.New("invalid scratch post-commit volume")
	}

	return volumes, true, s.replay.db.Delete(raw)
}

func (s postCommitVolumeIndex) visitUnexpected(ctx context.Context, visit func(postCommitTuple)) (retErr error) {
	if s.stored != nil {
		for key := range s.stored {
			visit(key)
		}

		return nil
	}
	prefix := []byte{replayPrefixPostCommit, postCommitStored}
	rows := s.replay.db.Iter(prefix, dal.PrefixUpperBound(prefix))
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for valid := rows.First(); valid; valid = rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw := rows.Key()[len(prefix):]
		var fields [3]string
		for i := range fields {
			size, n := binary.Uvarint(raw)
			if n <= 0 {
				return errors.New("invalid scratch post-commit field length")
			}
			raw = raw[n:]
			if size > uint64(len(raw)) {
				return errors.New("invalid scratch post-commit field")
			}
			fields[i], raw = string(raw[:size]), raw[size:]
		}
		if len(raw) != 0 {
			return errors.New("unexpected bytes in scratch post-commit key")
		}
		visit(postCommitTuple{fields[0], fields[1], fields[2]})
	}

	return rows.Error()
}

func (s postCommitVolumeIndex) close() error {
	if s.replay == nil {
		return nil
	}

	return s.replay.db.DeleteRange([]byte{replayPrefixPostCommit}, []byte{replayPrefixPostCommit + 1})
}
