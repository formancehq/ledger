package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"

	"github.com/formancehq/ledger/v3/internal/application/check/scratch"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	replayPrefixKnownTransactions = 'K'
	replayPrefixReverted          = 'D'
)

// reversionProjection tracks transaction existence and reverts during the
// forward log replay. The same replay-selected logs (including the existing
// fallback after the verified prefix) feed both bitsets.
type reversionProjection struct {
	replay   *replayStore
	known    replayBitWords
	reverted replayBitWords
}

func newReversionProjection(replay *replayStore) *reversionProjection {
	return &reversionProjection{
		replay:   replay,
		known:    replayBitWords{db: replay.db, prefix: replayPrefixKnownTransactions},
		reverted: replayBitWords{db: replay.db, prefix: replayPrefixReverted},
	}
}

// replayBitWords stores only touched uint64 words. Keep the last word in memory
// so consecutively allocated IDs can share one scratch write per 64 positions.
type replayBitWords struct {
	db     *scratch.Tree
	prefix byte
	ledger string
	index  uint64
	word   uint64
	loaded bool
	dirty  bool
}

// appendReversionKey orders canonical ledger names and indexes the same as
// the primary-store key. Unlike the primary store, this key preserves ledger
// names byte for byte, even when a fallback log contains a noncanonical name.
func appendReversionKey(buf []byte, prefix byte, ledger string, index uint64) []byte {
	buf = append(buf, prefix)
	buf = append(buf, ledger...)
	buf = append(buf, 0)

	return binary.BigEndian.AppendUint64(buf, index)
}

func (s *replayBitWords) load(ledger string, index uint64) error {
	if s.loaded && s.ledger == ledger && s.index == index {
		return nil
	}
	if err := s.flush(); err != nil {
		return err
	}

	var buf [dal.LedgerNameFixedSize + 10]byte
	key := appendReversionKey(buf[:0], s.prefix, ledger, index)
	var value [8]byte
	data, found, err := s.db.GetInto(key, value[:0])
	if err != nil {
		return fmt.Errorf("reading replay bitset word for ledger %q: %w", ledger, err)
	}
	var word uint64
	if found {
		if len(data) != 8 {
			return fmt.Errorf("invalid replay bitset word length for ledger %q: %d", ledger, len(data))
		}
		word = binary.LittleEndian.Uint64(data)
	}
	s.ledger, s.index, s.word, s.loaded = ledger, index, word, true

	return nil
}

func (s *replayBitWords) flush() error {
	if !s.dirty {
		return nil
	}
	var buf [dal.LedgerNameFixedSize + 10]byte
	key := appendReversionKey(buf[:0], s.prefix, s.ledger, s.index)
	var value [8]byte
	binary.LittleEndian.PutUint64(value[:], s.word)
	if err := s.db.Set(key, value[:]); err != nil {
		return fmt.Errorf("writing replay bitset word for ledger %q: %w", s.ledger, err)
	}
	s.dirty = false

	return nil
}

func (s *replayBitWords) setWord(ledger string, index, word uint64) error {
	if err := s.load(ledger, index); err != nil {
		return err
	}
	if s.word != word {
		s.word, s.dirty = word, true
	}

	return nil
}

func (s *replayBitWords) set(ledger string, txID uint64) error {
	if err := s.load(ledger, txID/64); err != nil {
		return err
	}

	return s.setWord(ledger, txID/64, s.word|(1<<(txID%64)))
}

func (s *replayBitWords) test(ledger string, txID uint64) (bool, error) {
	if err := s.load(ledger, txID/64); err != nil {
		return false, err
	}

	return s.word&(1<<(txID%64)) != 0, nil
}

func (p *reversionProjection) observe(ledger string, seq uint64, payload *commonpb.LedgerLogPayload, callback func(*servicepb.CheckStoreEvent)) error {
	switch order := payload.GetPayload().(type) {
	case *commonpb.LedgerLogPayload_CreatedTransaction:
		if tx := order.CreatedTransaction.GetTransaction(); tx != nil {
			return p.known.set(ledger, tx.GetId())
		}
	case *commonpb.LedgerLogPayload_RevertedTransaction:
		revert := order.RevertedTransaction
		if revert == nil {
			return nil
		}

		id := revert.GetRevertedTransactionId()
		known, err := p.known.test(ledger, id)
		if err != nil {
			return err
		}
		if !known {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
				fmt.Sprintf("log %d reverts non-existent transaction %d in ledger %q", seq, id, ledger),
				ledger, id))
		}

		reverted, err := p.reverted.test(ledger, id)
		if err != nil {
			return err
		}
		if reverted {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
				fmt.Sprintf("log %d double-reverts transaction %d in ledger %q", seq, id, ledger),
				ledger, id))
		}
		if err := p.reverted.set(ledger, id); err != nil {
			return err
		}
		if tx := revert.GetRevertTransaction(); tx != nil {
			return p.known.set(ledger, tx.GetId())
		}
	}

	return nil
}

// compare joins the sparse replay and persisted reversion words in key order.
// Only replay-live ledgers participate in the bit comparison; valid stored
// words for a non-live ledger produce one leftover finding for that ledger.
func (p *reversionProjection) compare(
	ctx context.Context,
	reader dal.PebbleReader,
	ledgerLive func(string) (bool, error),
	callback func(*servicepb.CheckStoreEvent),
) (retErr error) {
	if err := p.reverted.flush(); err != nil {
		return err
	}
	iter := p.replay.newPrefixIter(replayPrefixReverted)
	defer func() {
		if err := iter.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("closing replay reversion iterator: %w", err))
		}
	}()

	valid := iter.First()
	var (
		lastLedger string
		lastLive   bool
		liveCached bool
	)
	isLive := func(ledger string) (bool, error) {
		if liveCached && ledger == lastLedger {
			return lastLive, nil
		}
		live, err := ledgerLive(ledger)
		if err != nil {
			return false, err
		}
		lastLedger, lastLive, liveCached = ledger, live, true

		return live, nil
	}
	drain := func(until []byte) error {
		for valid && (until == nil || bytes.Compare(iter.Key(), until) < 0) {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := iter.Key()
			if len(key) < 10 || key[len(key)-9] != 0 {
				return fmt.Errorf("invalid replay reversion key %x", key)
			}
			ledger := string(key[1 : len(key)-9])
			live, err := isLive(ledger)
			if err != nil {
				return err
			}
			if live {
				word, err := readReplayReversionWord(iter)
				if err != nil {
					return err
				}
				index := binary.BigEndian.Uint64(key[len(key)-8:])
				if index > math.MaxUint64/64 {
					return fmt.Errorf("invalid replay reversion word index %d for ledger %q", index, ledger)
				}
				emitReversionDiff(ledger, index, word, 0, callback)
			}
			valid = iter.Next()
		}
		if err := iter.Error(); err != nil {
			return fmt.Errorf("iterating replay reversion words: %w", err)
		}

		return nil
	}

	var lastStoredLedger string
	var haveStoredLedger bool
	if err := query.ScanReversionWords(reader, func(row query.ReversionWordRow) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		reason := row.MalformedReason
		if reason == "" && row.Index > math.MaxUint64/64 {
			reason = "word index exceeds the uint64 transaction ID range"
		}
		if reason != "" {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
				fmt.Sprintf("malformed reversion row at key %x: %s", row.Key, reason), "", 0))

			return nil
		}

		var buf [dal.LedgerNameFixedSize + 10]byte
		key := appendReversionKey(buf[:0], replayPrefixReverted, row.Ledger, row.Index)
		if err := drain(key); err != nil {
			return err
		}
		live, err := isLive(row.Ledger)
		if err != nil {
			return err
		}
		if !live && (!haveStoredLedger || row.Ledger != lastStoredLedger) {
			callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH,
				fmt.Sprintf("stored reversion rows for non-live ledger %q: DeleteLedger removes them at apply, so they are unaudited leftovers", row.Ledger),
				row.Ledger, 0))
		}
		lastStoredLedger, haveStoredLedger = row.Ledger, true

		var derived uint64
		if valid && bytes.Equal(iter.Key(), key) {
			if live {
				derived, err = readReplayReversionWord(iter)
				if err != nil {
					return err
				}
			}
			valid = iter.Next()
		}
		if live {
			emitReversionDiff(row.Ledger, row.Index, derived, row.Bits, callback)
		}

		return nil
	}); err != nil {
		return err
	}

	return drain(nil)
}

func readReplayReversionWord(iter *scratch.Iterator) (uint64, error) {
	data, err := iter.ValueAndErr()
	if err != nil {
		return 0, fmt.Errorf("reading replay reversion word: %w", err)
	}
	if len(data) != 8 {
		return 0, fmt.Errorf("invalid replay reversion word length: %d", len(data))
	}

	return binary.LittleEndian.Uint64(data), nil
}

func emitReversionDiff(ledger string, index, derived, stored uint64, callback func(*servicepb.CheckStoreEvent)) {
	for diff := derived ^ stored; diff != 0; diff &= diff - 1 {
		bit := bits.TrailingZeros64(diff)
		id := index*64 + uint64(bit) // #nosec G115 -- The bit is in [0,63] because diff is nonzero.
		var message string
		if derived&(1<<bit) != 0 {
			message = fmt.Sprintf("reversion bit missing for tx %d in ledger %q: the audit reverts it but the stored bitset does not — the already-reverted gate would re-admit a double revert", id, ledger)
		} else {
			message = fmt.Sprintf("unaudited reversion bit for tx %d in ledger %q: the stored bitset marks it reverted but no audit-backed revert exists", id, ledger)
		}
		callback(errorEventWithTx(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH, message, ledger, id))
	}
}
