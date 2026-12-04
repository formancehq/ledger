package check

import (
	"bytes"
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// walkAuditProjection joins live and canonical replay attribute rows by
// physical key. Neither the live nor audited set is collected in memory.
func walkAuditProjection[T proto.Message](
	ctx context.Context,
	reader dal.PebbleReader, audited dal.OrderedReader,
	attr *attributes.Attribute[T],
	visit func(key []byte, stored, expected T) error,
) (retErr error) {
	live, err := attr.NewOrderedStreamingIter(primaryOrderedReader{reader}, nil)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, live.Close()) }()
	replay, err := attr.NewOrderedStreamingIter(audited, nil)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, replay.Close()) }()

	for liveOK, replayOK := live.Next(), replay.Next(); ; {
		if err := errors.Join(ctx.Err(), live.Err(), replay.Err()); err != nil {
			return err
		}
		if !liveOK && !replayOK {
			return nil
		}

		var key []byte
		var stored, expected T
		takeLive, takeReplay := liveOK, replayOK
		if liveOK && replayOK {
			order := bytes.Compare(live.Entry().CanonicalKey, replay.Entry().CanonicalKey)
			takeLive, takeReplay = order <= 0, order >= 0
		}
		if takeLive {
			entry := live.Entry()
			key, stored = entry.CanonicalKey, entry.Value
		}
		if takeReplay {
			entry := replay.Entry()
			key, expected = entry.CanonicalKey, entry.Value
		}
		if err := visit(key, stored, expected); err != nil {
			return err
		}

		if takeLive {
			liveOK = live.Next()
		}
		if takeReplay {
			replayOK = replay.Next()
		}
	}
}
