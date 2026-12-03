package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// mergeProjection compares the union of live and replay rows without retaining
// the scanned values. Both keyspaces sort by the same raw key after removing
// their respective fixed prefixes. Join on those bytes: a persisted alias that
// decodes to the same logical key must not satisfy the canonical row.
//
// visit receives the zero value for an absent side; the key is borrowed only
// until visit returns. The decoder can skip a replay row entirely, or visit it
// with a zero value to represent an explicit deletion.
func mergeProjection[T proto.Message](
	ctx context.Context,
	reader dal.PebbleReader,
	attr *attributes.Attribute[T],
	replay *replayStore,
	prefix byte,
	name string,
	decode func(key, value []byte) (T, bool, error),
	visit func(key []byte, actual, expected T),
) (retErr error) {
	if ctx.Err() != nil {
		return nil
	}

	liveIter, err := attr.NewStreamingIter(reader, nil)
	if err != nil {
		return fmt.Errorf("failed to create live %s iterator: %w", name, err)
	}
	defer func() {
		if err := liveIter.Close(); err != nil && retErr == nil {
			retErr = fmt.Errorf("closing live %s iterator: %w", name, err)
		}
	}()

	replayIter, err := replay.newPrefixIter(prefix)
	if err != nil {
		return fmt.Errorf("failed to create replay %s iterator: %w", name, err)
	}
	defer func() {
		if err := replayIter.Close(); err != nil && retErr == nil {
			retErr = fmt.Errorf("closing replay %s iterator: %w", name, err)
		}
	}()

	liveOK, replayOK := liveIter.Next(), replayIter.First()
	for {
		// Exhaustion after a read failure is not an absent row. Check before
		// comparing so the other side cannot produce spurious findings.
		if err := liveIter.Err(); err != nil {
			return fmt.Errorf("live %s iterator error: %w", name, err)
		}
		if !replayOK {
			if err := replayIter.Error(); err != nil {
				return fmt.Errorf("closing replay %s iterator: %w", name, err)
			}
		}
		if (!liveOK && !replayOK) || ctx.Err() != nil {
			return nil
		}

		var live attributes.ComputedEntry[T]
		if liveOK {
			live = liveIter.Entry()
		}
		var replayKey []byte
		if replayOK {
			replayKey = replayIter.Key()[1:]
		}

		takeLive, takeReplay := liveOK, replayOK
		if liveOK && replayOK {
			order := bytes.Compare(live.CanonicalKey, replayKey)
			takeLive, takeReplay = order <= 0, order >= 0
		}

		var (
			key              []byte
			actual, expected T
			hasExpected      bool
		)
		if takeLive {
			key, actual = live.CanonicalKey, live.Value
		}
		if takeReplay {
			key = replayKey
			raw, err := replayIter.ValueAndErr()
			if err != nil {
				if prefix == replayPrefixTransaction {
					return fmt.Errorf("reading replay transaction value: %w", err)
				}

				return fmt.Errorf("reading replay %s: %w", name, err)
			}
			expected, hasExpected, err = decode(key, raw)
			if err != nil {
				return err
			}
		}
		if takeLive || hasExpected {
			visit(key, actual, expected)
		}

		if takeLive {
			liveOK = liveIter.Next()
		}
		if takeReplay {
			replayOK = replayIter.Next()
		}
	}
}

func decodeReplayVolume(_ []byte, raw []byte) (*raftcmdpb.VolumePair, bool, error) {
	pair, err := decodeReplayVolumePair(raw)
	if err != nil {
		return nil, false, fmt.Errorf("unmarshaling replay volume: %w", err)
	}

	return pair, true, nil
}

func decodeReplayMetadata(_ []byte, raw []byte) (*commonpb.MetadataValue, bool, error) {
	if len(raw) == 0 {
		return nil, false, nil
	}
	if raw[0] == metaFlagDeleted {
		return nil, true, nil
	}
	value := &commonpb.MetadataValue{}
	if err := value.UnmarshalVT(raw[1:]); err != nil {
		return nil, false, fmt.Errorf("unmarshaling replay metadata value: %w", err)
	}

	return value, true, nil
}

func decodeReplayTransaction(key, raw []byte) (*commonpb.TransactionState, bool, error) {
	// The merge operator prefixes its finalized state with this tag.
	if len(raw) == 0 || raw[0] != txOpFinalized {
		return nil, false, fmt.Errorf("malformed replay transaction tag at key %x", key)
	}
	state := &commonpb.TransactionState{}
	if err := state.UnmarshalVT(raw[1:]); err != nil {
		return nil, false, fmt.Errorf("unmarshaling replay transaction at key %x: %w", key, err)
	}

	return state, true, nil
}

func decodeReplayReference(_ []byte, raw []byte) (*commonpb.TransactionReferenceValue, bool, error) {
	if len(raw) != 8 {
		return nil, false, fmt.Errorf("replay reference value has %d bytes, want 8", len(raw))
	}

	return &commonpb.TransactionReferenceValue{
		TransactionId: binary.BigEndian.Uint64(raw),
	}, true, nil
}
