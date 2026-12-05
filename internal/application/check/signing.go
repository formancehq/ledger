package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	replayPrefixSigningKey     = 'k'
	replayPrefixSigningChild   = 'c'
	replayPrefixSigningQueue   = 'j'
	replayPrefixSigningFinding = 'f'
)

// Physical finding order preserves the previous class-then-key-ID sort.
const (
	signingClassUndecodable byte = iota
	signingClassMissing
	signingClassUnaudited
	signingClassPublicKey
	signingClassParent
	signingClassConfig
	signingClassIncomplete
)

// signingVerifier folds only successful, chain-verified orders. It never uses
// the replica under verification to derive keys or cascade membership.
type signingVerifier struct {
	replay            *replayStore
	requireSignatures bool
	liveTruncated     bool
}

func newSigningVerifier(replay *replayStore) *signingVerifier {
	return &signingVerifier{replay: replay}
}

func (v *signingVerifier) markLiveTruncated() { v.liveTruncated = true }

func (v *signingVerifier) applyOrder(ctx context.Context, order *raftcmdpb.Order) error {
	switch payload := order.GetSystemScoped().GetPayload().(type) {
	case *raftcmdpb.SystemScopedOrder_RegisterSigningKey:
		key := payload.RegisterSigningKey

		return v.register(key.GetKeyId(), key.GetParentKeyId(), key.GetPublicKey())
	case *raftcmdpb.SystemScopedOrder_RevokeSigningKey:
		key := payload.RevokeSigningKey
		if key.GetCascade() {
			return v.cascade(ctx, key.GetKeyId())
		}

		return v.remove(key.GetKeyId())
	case *raftcmdpb.SystemScopedOrder_SetSigningConfig:
		v.requireSignatures = payload.SetSigningConfig.GetRequireSignatures()
	}

	return nil
}

func signingChildPrefix(parent string) []byte {
	prefix := binary.AppendUvarint([]byte{replayPrefixSigningChild}, uint64(len(parent)))

	return append(prefix, parent...)
}

func (v *signingVerifier) register(id, parent string, publicKey []byte) error {
	// A historical registration may replace a key, including its parent edge.
	if err := v.remove(id); err != nil {
		return err
	}
	data, err := (&commonpb.SigningKey{PublicKey: publicKey, ParentKeyId: parent}).MarshalVT()
	if err != nil {
		return fmt.Errorf("encoding audit signing key: %w", err)
	}
	if err := v.replay.db.Set(replayKey(replayPrefixSigningKey, []byte(id)), data); err != nil {
		return fmt.Errorf("writing audit signing key: %w", err)
	}
	if err := v.replay.db.Set(append(signingChildPrefix(parent), id...), nil); err != nil {
		return fmt.Errorf("writing audit signing edge: %w", err)
	}

	return nil
}

func (v *signingVerifier) remove(id string) error {
	key := replayKey(replayPrefixSigningKey, []byte(id))
	raw, found, err := v.replay.db.Get(key)
	if err != nil {
		return fmt.Errorf("reading audit signing key: %w", err)
	}
	if !found {
		return nil
	}
	var entry commonpb.SigningKey
	if err := entry.UnmarshalVT(raw); err != nil {
		return fmt.Errorf("decoding audit signing key: %w", err)
	}
	if err := v.replay.db.Delete(append(signingChildPrefix(entry.GetParentKeyId()), id...)); err != nil {
		return fmt.Errorf("removing audit signing edge: %w", err)
	}
	if err := v.replay.db.Delete(key); err != nil {
		return fmt.Errorf("removing audit signing key: %w", err)
	}

	return nil
}

func signingQueueKey(position uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{replayPrefixSigningQueue}, position)
}

// A child has only one current parent. Removing its incoming edge when it is
// discovered prevents revisits, including cycles back to the root. A queue
// entry is still needed for any outgoing edges, even if the root did not exist.
func (v *signingVerifier) cascade(ctx context.Context, root string) error {
	if err := v.remove(root); err != nil {
		return err
	}
	next := uint64(0)
	if err := v.enqueueChildren(ctx, root, &next); err != nil {
		return err
	}
	// Enqueuing grandchildren advances next. Recheck the tail on each step.
	for pos := uint64(0); ; pos++ {
		if pos == next {
			break
		}
		key := signingQueueKey(pos)
		id, found, err := v.replay.db.Get(key)
		if err != nil {
			return fmt.Errorf("reading audit signing cascade queue: %w", err)
		}
		if !found {
			return fmt.Errorf("missing audit signing cascade queue entry at %d", pos)
		}
		if err := v.enqueueChildren(ctx, string(id), &next); err != nil {
			return err
		}
		if err := v.replay.db.Delete(key); err != nil {
			return fmt.Errorf("advancing audit signing cascade queue: %w", err)
		}
	}

	return nil
}

func (v *signingVerifier) enqueueChildren(ctx context.Context, parent string, next *uint64) error {
	prefix := signingChildPrefix(parent)
	iter := v.replay.db.Iter(prefix, dal.PrefixUpperBound(prefix))

	for hasChild := iter.First(); hasChild; hasChild = iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := string(iter.Key()[len(prefix):])
		if err := v.remove(id); err != nil {
			return err
		}
		if err := v.replay.db.Set(signingQueueKey(*next), []byte(id)); err != nil {
			return fmt.Errorf("writing audit signing cascade queue: %w", err)
		}
		(*next)++
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("iterating audit signing children: %w", err)
	}

	return nil
}

func (v *signingVerifier) compare(ctx context.Context, reader dal.PebbleReader, callback func(*servicepb.CheckStoreEvent)) (retErr error) {
	defer func() {
		retErr = errors.Join(retErr, v.replay.db.DeleteRange([]byte{replayPrefixSigningFinding}, []byte{replayPrefixSigningFinding + 1}))
	}()

	storedRequireSignatures, err := query.ReadSigningConfig(reader)
	if err != nil {
		return fmt.Errorf("reading the stored signing config: %w", err)
	}

	if err := replayRowJoin(ctx, reader, []byte{dal.ZoneGlobal, dal.SubGlobSigningKey}, v.replay, replayPrefixSigningKey, v.compareRow); err != nil {
		return fmt.Errorf("reading signing projections: %w", err)
	}

	switch {
	case v.liveTruncated:
		if err := v.addFinding(signingClassIncomplete, "", "signing state could not be verified over the whole history: the audit range was "+
			"cut short by a hash chain break, so every signing order recorded after it is unread. "+
			"The key and config comparisons are skipped for this run rather than reported against "+
			"a partial expectation"); err != nil {
			return err
		}
	case storedRequireSignatures != v.requireSignatures:
		if err := v.addFinding(signingClassConfig, "", fmt.Sprintf(
			"stored require-signatures flag is %t, but the audited SetSigningConfig orders derive %t",
			storedRequireSignatures, v.requireSignatures)); err != nil {
			return err
		}
	}

	return v.emitFindings(ctx, callback)
}

func (v *signingVerifier) compareRow(raw []byte, stored, expected *[]byte) error {
	id := string(raw)
	var actual query.SigningKeyEntry
	var present bool
	if stored != nil {
		actual, present = query.DecodeSigningKeyValue(*stored)
		if !present {
			if err := v.addFinding(signingClassUndecodable, id, fmt.Sprintf(
				"signing key %q has an undecodable stored row: %s (value length %d)",
				id, query.ShortSigningKeyValue, len(*stored))); err != nil {
				return err
			}
		}
	}

	// Malformed rows are evidence even when audit coverage is incomplete.
	if v.liveTruncated {
		return nil
	}
	switch {
	case expected == nil && present:
		return v.addFinding(signingClassUnaudited, id, fmt.Sprintf(
			"stored signing key %q has no audited registration (injected, or an audited revocation was lost)", id))
	case expected != nil && !present:
		return v.addFinding(signingClassMissing, id, fmt.Sprintf(
			"signing key %q was registered by an audited order but missing from the store", id))
	case expected == nil:
		return nil
	}

	var key commonpb.SigningKey
	if err := key.UnmarshalVT(*expected); err != nil {
		return fmt.Errorf("decoding audit signing key: %w", err)
	}
	if !bytes.Equal(key.GetPublicKey(), actual.PublicKey) {
		if err := v.addFinding(signingClassPublicKey, id, fmt.Sprintf(
			"signing key %q has stored public-key bytes that differ from the audited registration", id)); err != nil {
			return err
		}
	}
	if key.GetParentKeyId() != actual.ParentKeyID {
		return v.addFinding(signingClassParent, id, fmt.Sprintf(
			"signing key %q has stored parent_key_id %q, but the audited registration declares %q",
			id, actual.ParentKeyID, key.GetParentKeyId()))
	}

	return nil
}

func (v *signingVerifier) addFinding(class byte, id, message string) error {
	key := append([]byte{replayPrefixSigningFinding, class}, id...)
	if err := v.replay.db.Set(key, []byte(message)); err != nil {
		return fmt.Errorf("writing signing finding: %w", err)
	}

	return nil
}

func (v *signingVerifier) emitFindings(ctx context.Context, callback func(*servicepb.CheckStoreEvent)) (retErr error) {
	iter := v.replay.newPrefixIter(replayPrefixSigningFinding)
	defer func() { retErr = errors.Join(retErr, iter.Close()) }()
	for valid := iter.First(); valid; valid = iter.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := iter.Key()
		if len(key) < 2 {
			return fmt.Errorf("invalid signing finding key %x", key)
		}
		kind := servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SIGNING_KEY_MISMATCH
		switch key[1] {
		case signingClassConfig:
			kind = servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SIGNING_CONFIG_MISMATCH
		case signingClassIncomplete:
			kind = servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SIGNING_VERIFICATION_INCOMPLETE
		}
		msg, err := iter.ValueAndErr()
		if err != nil {
			return fmt.Errorf("reading signing finding: %w", err)
		}
		callback(errorEvent(kind, string(msg), 0, "", "", ""))
	}

	return iter.Error()
}
