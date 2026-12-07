package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	domainreplay "github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	replayPrefixPendingPurge = 'p'
	maxInlinePurgePostings   = 256
	maxInlinePurgeBytes      = 64 << 10
)

type ephemeralPurgeBuffer struct {
	ctx    context.Context
	replay *replayStore
	inline *domainreplay.EphemeralPurgeBuffer
	count  int
	bytes  int
	next   uint64
}

func newEphemeralPurgeBuffer(ctx context.Context, replay *replayStore) *ephemeralPurgeBuffer {
	return &ephemeralPurgeBuffer{ctx: ctx, replay: replay, inline: domainreplay.NewEphemeralPurgeBuffer()}
}

func (b *ephemeralPurgeBuffer) add(ledger string, postings []*commonpb.Posting) error {
	if len(postings) == 0 {
		return nil
	}
	if b.inline != nil {
		if b.canKeepInline(ledger, postings) {
			b.inline.Add(ledger, postings)

			return nil
		}
		if err := b.inline.VisitPostings(b.addOnDisk); err != nil {
			return err
		}
		b.inline = nil
	}

	return b.addOnDisk(ledger, postings)
}

func (b *ephemeralPurgeBuffer) canKeepInline(ledger string, postings []*commonpb.Posting) bool {
	if len(postings) > maxInlinePurgePostings-b.count || len(ledger) > maxInlinePurgeBytes-b.bytes {
		return false
	}
	// Charge the ledger name for each buffered call. Bound pointer/slice
	// overhead separately so tiny or repeated postings cannot bypass the cap.
	remaining := maxInlinePurgeBytes - b.bytes - len(ledger)
	for _, p := range postings {
		size := p.SizeVT()
		if size > remaining {
			return false
		}
		remaining -= size
	}
	b.bytes = maxInlinePurgeBytes - remaining
	b.count += len(postings)

	return true
}

func (b *ephemeralPurgeBuffer) nextOrdinal() (uint64, error) {
	if b.next == math.MaxUint64 {
		return 0, errors.New("ephemeral purge scratch ordinal exhausted")
	}
	b.next++

	return b.next, nil
}

func (b *ephemeralPurgeBuffer) ordinal(key []byte) (uint64, error) {
	value, found, err := b.replay.db.Get(key)
	if err != nil {
		return 0, err
	}
	if found {
		if len(value) != 8 {
			return 0, errors.New("invalid ephemeral purge scratch ordinal")
		}

		return binary.BigEndian.Uint64(value), nil
	}
	next, err := b.nextOrdinal()
	if err != nil {
		return 0, err
	}

	return next, b.replay.db.Set(key, binary.BigEndian.AppendUint64(nil, next))
}

func (b *ephemeralPurgeBuffer) addOnDisk(ledger string, postings []*commonpb.Posting) error {
	ledgerOrder, err := b.ordinal(append([]byte{replayPrefixPendingPurge, 0}, ledger...))
	if err != nil {
		return fmt.Errorf("recording ephemeral purge ledger: %w", err)
	}

	for _, posting := range postings {
		if err := b.ctx.Err(); err != nil {
			return err
		}
		source, destination := posting.GetSource(), posting.GetDestination()
		for position, addr := range [...]string{source, destination} {
			if addr == "world" || (position == 1 && destination == source) {
				continue
			}
			accountKey := binary.BigEndian.AppendUint64([]byte{replayPrefixPendingPurge, 1}, ledgerOrder)
			accountOrder, err := b.ordinal(append(accountKey, addr...))
			if err != nil {
				return fmt.Errorf("recording ephemeral purge account: %w", err)
			}
			touchOrder, err := b.nextOrdinal()
			if err != nil {
				return err
			}
			key := binary.BigEndian.AppendUint64([]byte{replayPrefixPendingPurge, 2}, ledgerOrder)
			key = binary.BigEndian.AppendUint64(key, accountOrder)
			key = binary.BigEndian.AppendUint64(key, touchOrder)

			var data []byte
			for _, field := range [...]string{ledger, addr, posting.GetAsset(), posting.GetColor()} {
				data = binary.AppendUvarint(data, uint64(len(field)))
				data = append(data, field...)
			}
			if err := b.replay.db.Set(key, data); err != nil {
				return fmt.Errorf("writing ephemeral purge candidate: %w", err)
			}
		}
	}

	return nil
}

func (b *ephemeralPurgeBuffer) flush(match domainreplay.MatchAccountType, collector domainreplay.ExclusionCollector) error {
	if b.inline != nil {
		if err := b.inline.Flush(b.replay, match, collector); err != nil {
			return err
		}
	} else {
		if err := b.flushDisk(match, collector); err != nil {
			return err
		}
		// All rows belong to the just-completed proposal. Do not retain
		// candidates or their ordinals across a boundary.
		if err := b.replay.db.DeleteRange([]byte{replayPrefixPendingPurge}, []byte{replayPrefixPendingPurge + 1}); err != nil {
			return fmt.Errorf("clearing ephemeral purge candidates: %w", err)
		}
		b.inline = domainreplay.NewEphemeralPurgeBuffer()
	}
	b.next, b.bytes, b.count = 0, 0, 0

	return nil
}

func (b *ephemeralPurgeBuffer) flushDisk(match domainreplay.MatchAccountType, collector domainreplay.ExclusionCollector) (retErr error) {
	prefix := []byte{replayPrefixPendingPurge, 2}
	rows := b.replay.db.Iter(prefix, dal.PrefixUpperBound(prefix))
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()

	var lastAccount [16]byte
	var seenAccount, ephemeral bool
	for valid := rows.First(); valid; valid = rows.Next() {
		if err := b.ctx.Err(); err != nil {
			return err
		}
		key := rows.Key()
		if len(key) != len(prefix)+24 {
			return fmt.Errorf("invalid ephemeral purge candidate key %x", key)
		}
		group := key[len(prefix) : len(prefix)+len(lastAccount)]
		newAccount := !seenAccount || !bytes.Equal(group, lastAccount[:])
		if !newAccount && !ephemeral {
			continue
		}
		raw, err := rows.ValueAndErr()
		if err != nil {
			return fmt.Errorf("reading ephemeral purge candidate: %w", err)
		}
		fields, err := decodePurgeCandidate(raw)
		if err != nil {
			return err
		}
		ledger, account, asset, color := fields[0], fields[1], fields[2], fields[3]
		if newAccount {
			copy(lastAccount[:], group)
			seenAccount = true
			t, err := match(ledger, account)
			if err != nil {
				return fmt.Errorf("matching replay account type: %w", err)
			}
			ephemeral = t != nil && t.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		}
		if ephemeral {
			if err := domainreplay.PurgeEphemeralVolume(b.replay, ledger, account, asset, color, collector); err != nil {
				return err
			}
		}
	}

	return rows.Error()
}

func decodePurgeCandidate(raw []byte) ([4]string, error) {
	var fields [4]string
	for i := range fields {
		size, width := binary.Uvarint(raw)
		if width <= 0 {
			return fields, errors.New("invalid ephemeral purge candidate length")
		}
		raw = raw[width:]
		if size > uint64(len(raw)) {
			return fields, errors.New("invalid ephemeral purge candidate field")
		}
		fields[i], raw = string(raw[:size]), raw[size:]
	}
	if len(raw) != 0 {
		return fields, errors.New("unexpected ephemeral purge candidate data")
	}

	return fields, nil
}
