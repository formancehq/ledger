package check

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// replayRowJoin compares raw rows from two different physical keyspaces.
// The caller sees comparable suffixes. A nil value pointer means there was
// no row on that side; a present protobuf may encode to zero bytes.
func replayRowJoin(
	ctx context.Context,
	reader dal.PebbleReader,
	storedPrefix []byte,
	replay *replayStore,
	replayPrefix byte,
	visit func(key []byte, stored, expected *[]byte) error,
) (retErr error) {
	stored, err := openPrimaryScan(reader, storedPrefix, dal.PrefixUpperBound(storedPrefix))
	if err != nil {
		return fmt.Errorf("opening stored projection %x: %w", storedPrefix, err)
	}
	defer func() { retErr = errors.Join(retErr, stored.Close()) }()

	expected := replay.newPrefixIter(replayPrefix)
	defer func() { retErr = errors.Join(retErr, expected.Close()) }()

	for hasStored, hasExpected := stored.First(), expected.First(); ; {
		if err := errors.Join(ctx.Err(), stored.Error(), expected.Error()); err != nil {
			return err
		}
		if !hasStored && !hasExpected {
			return nil
		}
		takeStored, takeExpected := hasStored, hasExpected
		if hasStored && hasExpected {
			order := bytes.Compare(stored.Key()[len(storedPrefix):], expected.Key()[1:])
			takeStored, takeExpected = order <= 0, order >= 0
		}
		var (
			key           []byte
			live, derived *[]byte
		)
		if takeStored {
			key = stored.Key()[len(storedPrefix):]
			data, err := stored.ValueAndErr()
			if err != nil {
				return fmt.Errorf("reading stored projection %x: %w", storedPrefix, err)
			}
			live = &data
		}
		if takeExpected {
			key = expected.Key()[1:]
			data, err := expected.ValueAndErr()
			if err != nil {
				return fmt.Errorf("reading replay projection %q: %w", replayPrefix, err)
			}
			derived = &data
		}
		if err := visit(key, live, derived); err != nil {
			return err
		}
		if takeStored {
			hasStored = stored.Next()
		}
		if takeExpected {
			hasExpected = expected.Next()
		}
	}
}
