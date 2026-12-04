package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

const replayPrefixExclusion = 'E'

type exclusionSource byte

const (
	storedExclusion exclusionSource = iota
	auditedExclusion
)

type exclusionProjection struct{ replay *replayStore }

// Keep the exact strings from each source. VolumeKey's encoding
// canonicalizes assets and truncates ledger names; doing that here could
// make a malformed annotation compare equal to a replay-derived exclusion.
func exclusionKey(source exclusionSource, ledger, account, asset, color string) []byte {
	key := []byte{replayPrefixExclusion}
	for _, part := range [...]string{ledger, account, asset, color} {
		key = binary.AppendUvarint(key, uint64(len(part)))
		key = append(key, part...)
	}

	return append(key, byte(source))
}

func (p exclusionProjection) add(source exclusionSource, ledger, account, asset, color string) error {
	if err := p.replay.db.Set(exclusionKey(source, ledger, account, asset, color), nil); err != nil {
		return fmt.Errorf("writing replay exclusion: %w", err)
	}

	return nil
}

func (p exclusionProjection) contains(key domain.VolumeKey) (bool, error) {
	found, err := p.replay.db.Has(exclusionKey(auditedExclusion, key.LedgerName, key.Account, key.Asset, key.Color))
	if err != nil {
		return false, fmt.Errorf("reading replay exclusion: %w", err)
	}

	return found, nil
}

// Compare ledger-wide unions as before: duplicate annotations converge to a
// single row per source, and moving a record within one ledger is invisible
// to this pass (EN-1329). The source byte sorts both versions of a tuple
// next to each other, so only one unmatched key must survive an advance.
func (p exclusionProjection) compare(ctx context.Context, callback func(*servicepb.CheckStoreEvent)) (retErr error) {
	iter := p.replay.newPrefixIter(replayPrefixExclusion)
	defer func() { retErr = errors.Join(retErr, iter.Close()) }()

	var pending []byte
	for valid := iter.First(); valid; {
		if err := ctx.Err(); err != nil {
			return err
		}
		pending = append(pending[:0], iter.Key()...)
		valid = iter.Next()
		if err := iter.Error(); err != nil {
			return fmt.Errorf("iterating replay exclusions: %w", err)
		}
		if len(pending) < 6 {
			return errors.New("invalid replay exclusion key")
		}
		tuple := pending[:len(pending)-1]
		if valid {
			next := iter.Key()
			if len(next) > 0 && bytes.Equal(tuple, next[:len(next)-1]) {
				valid = iter.Next()

				continue
			}
		}

		var fields [4]string
		raw := tuple[1:]
		for i := range fields {
			size, n := binary.Uvarint(raw)
			if n <= 0 {
				return errors.New("invalid replay exclusion length")
			}
			raw = raw[n:]
			if size > uint64(len(raw)) {
				return errors.New("invalid replay exclusion field")
			}
			fields[i], raw = string(raw[:size]), raw[size:]
		}
		ledger, account, asset := fields[0], fields[1], fields[2]
		var message string
		switch exclusionSource(pending[len(pending)-1]) {
		case storedExclusion:
			message = fmt.Sprintf("exclusion record for %q/%q exists in projections (AppliedProposal/LedgerLog) but not in the replay-derived set", account, asset)
		case auditedExclusion:
			message = fmt.Sprintf("replay-derived exclusion for %q/%q is missing from projections (AppliedProposal/LedgerLog)", account, asset)
		default:
			return errors.New("invalid replay exclusion source")
		}
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_EXCLUSION_RECORD_MISMATCH,
			message, 0, ledger, account, asset))
	}
	if err := iter.Error(); err != nil {
		return fmt.Errorf("iterating replay exclusions: %w", err)
	}

	return nil
}
