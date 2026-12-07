package query

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/pkg/bitset"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// MalformedReversionRow describes a SubPLReversions row whose key or value
// does not decode as a reversion word. The runtime readers skip such rows;
// they are reported so the checker can surface them as integrity events
// instead of silently narrowing the comparison, and so recovery can log them.
type MalformedReversionRow struct {
	Key    []byte
	Reason string
}

// ReversionWordRow is a physical reversion row. Key is valid only for the
// duration of the visit, and a malformed row does not carry a word.
type ReversionWordRow struct {
	Key             []byte
	Ledger          string
	Index           uint64
	Bits            uint64
	MalformedReason string
}

// ScanReversionWords visits reversion words in physical key order without
// building per-ledger bitsets. A malformed row is passed to the visitor but
// never interpreted as a canonical word.
func ScanReversionWords(reader dal.PebbleReader, visit func(ReversionWordRow) error) (retErr error) {
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: []byte{dal.ZonePerLedger, dal.SubPLReversions},
		UpperBound: []byte{dal.ZonePerLedger, dal.SubPLReversions + 1},
	})
	if err != nil {
		return fmt.Errorf("creating reversions iterator: %w", err)
	}

	defer func() {
		if err := iter.Close(); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("closing reversions iterator: %w", err))
		}
	}()

	for iter.First(); iter.Valid(); iter.Next() {
		row, err := readReversionWord(iter)
		if err != nil {
			return err
		}
		if err := visit(row); err != nil {
			return err
		}
	}

	if err := iter.Error(); err != nil {
		return fmt.Errorf("iterating reversions: %w", err)
	}

	return nil
}

func readReversionWord(iter *pebble.Iterator) (ReversionWordRow, error) {
	row := ReversionWordRow{Key: iter.Key()}
	// Key: [zone][sub-zone][ledger name padded to 64 bytes][word index BE].
	if len(row.Key) != 2+dal.LedgerNameFixedSize+8 {
		row.MalformedReason = "key length differs from the reversion word layout"

		return row, nil
	}

	name, padding, _ := bytes.Cut(row.Key[2:2+dal.LedgerNameFixedSize], []byte{0})
	if bytes.Count(padding, []byte{0}) != len(padding) {
		row.MalformedReason = "noncanonical key encoding"

		return row, nil
	}

	row.Ledger = string(name)
	row.Index = binary.BigEndian.Uint64(row.Key[2+dal.LedgerNameFixedSize:])

	val, err := iter.ValueAndErr()
	if err != nil {
		return row, fmt.Errorf("reading reversion word for ledger %q: %w", row.Ledger, err)
	}

	if len(val) < 8 {
		row.MalformedReason = "value shorter than a bitset word"

		return row, nil
	}

	row.Bits = binary.LittleEndian.Uint64(val)

	return row, nil
}

// ReadReversions loads all per-ledger reversion bitsets for FSM recovery.
// Rows that do not decode are skipped and returned in the malformed slice.
func ReadReversions(reader dal.PebbleReader) (map[string]*bitset.Bitset, []MalformedReversionRow, error) {
	result := make(map[string]*bitset.Bitset)
	var malformed []MalformedReversionRow
	if err := ScanReversionWords(reader, func(row ReversionWordRow) error {
		if row.MalformedReason != "" {
			malformed = append(malformed, MalformedReversionRow{
				Key:    bytes.Clone(row.Key),
				Reason: row.MalformedReason,
			})

			return nil
		}

		bs, ok := result[row.Ledger]
		if !ok {
			bs = &bitset.Bitset{}
			result[row.Ledger] = bs
		}
		bs.SetWord(row.Index, row.Bits)

		return nil
	}); err != nil {
		return nil, nil, err
	}

	return result, malformed, nil
}

// ReadReversionBitset loads a single ledger's reversion bitset from Pebble.
// It scans only that ledger's words rather than every ledger's (unlike
// ReadReversions) and returns a never-nil bitset — empty when the ledger has no
// reversions.
func ReadReversionBitset(reader dal.PebbleReader, ledgerName string) (*bitset.Bitset, error) {
	prefix := make([]byte, 2+dal.LedgerNameFixedSize)
	prefix[0] = dal.ZonePerLedger
	prefix[1] = dal.SubPLReversions
	copy(prefix[2:], ledgerName)

	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: readstore.IncrementBytes(prefix),
	})
	if err != nil {
		return nil, fmt.Errorf("creating reversion iterator for ledger %q: %w", ledgerName, err)
	}

	defer func() { _ = iter.Close() }()

	bs := &bitset.Bitset{}

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) < 2+dal.LedgerNameFixedSize+8 {
			continue
		}

		wordIndex := binary.BigEndian.Uint64(key[2+dal.LedgerNameFixedSize:])

		val, err := iter.ValueAndErr()
		if err != nil {
			return nil, fmt.Errorf("reading reversion word for ledger %q: %w", ledgerName, err)
		}

		if len(val) < 8 {
			continue
		}

		bs.SetWord(wordIndex, binary.LittleEndian.Uint64(val))
	}

	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("iterating reversions for ledger %q: %w", ledgerName, err)
	}

	return bs, nil
}
