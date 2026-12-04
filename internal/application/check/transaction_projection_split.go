package check

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/transactionrecord"
)

type emitTransactionMismatch func(string, domain.TransactionKey)

func (c *Checker) compareSplitTransactions(ctx context.Context, reader dal.PebbleReader, replay *replayStore, emit emitTransactionMismatch) {
	fieldZone := transactionrecord.FieldZone()
	primaryRows, err := openPrimaryScan(reader, fieldZone, dal.PrefixUpperBound(fieldZone))
	if err != nil {
		emit(fmt.Sprintf("opening stored transaction fields: %v", err), domain.TransactionKey{})

		return
	}
	defer func() { _ = primaryRows.Close() }() // Errors propagate through the scan.
	primary := primaryTransactionFields{rows: primaryRows, valid: primaryRows.First()}
	metadataRows := replay.newPrefixIter(replayPrefixTransactionMetadata)
	defer func() { _ = metadataRows.Close() }() // Errors propagate through the scan.
	postingRows := replay.newPrefixIter(replayPrefixTransactionPosting)
	defer func() { _ = postingRows.Close() }()
	metadata := transactionFieldScan{rows: metadataRows, valid: metadataRows.First()}
	postings := transactionFieldScan{rows: postingRows, valid: postingRows.First()}
	if err := errors.Join(primaryRows.Error(), metadataRows.Error(), postingRows.Error()); err != nil {
		emit(fmt.Sprintf("starting transaction scans: %v", err), domain.TransactionKey{})

		return
	}

	err = replayRowJoin(ctx, reader, []byte{dal.ZoneAttributes, dal.SubAttrTransaction}, replay, replayPrefixTransaction,
		func(key []byte, actual, expected *[]byte) error {
			return compareSplitTransaction(ctx, key, actual, expected, &primary, &metadata, &postings, emit)
		})
	if err != nil {
		if ctx.Err() == nil {
			emit(err.Error(), domain.TransactionKey{})
		}

		return
	}
	if err := primaryRows.Close(); err != nil {
		emit(fmt.Sprintf("closing stored transaction fields: %v", err), domain.TransactionKey{})

		return
	}
	if err := verifyTransactionFieldOwners(ctx, reader, true, emit); err != nil && ctx.Err() == nil {
		emit(err.Error(), domain.TransactionKey{})
	}
}

func compareSplitTransaction(
	ctx context.Context,
	key []byte,
	actual, expected *[]byte,
	primary *primaryTransactionFields,
	metadata, postings *transactionFieldScan,
	emit emitTransactionMismatch,
) error {
	var tx domain.TransactionKey
	if err := tx.Unmarshal(key); err != nil {
		emit(fmt.Sprintf("unparseable transaction projection key %x: %v", key, err), domain.TransactionKey{})

		return nil
	}
	if err := transactionrecord.ValidateCanonicalKey(key); err != nil {
		emit(fmt.Sprintf("noncanonical transaction projection key %x", key), tx)

		return nil
	}
	if actual == nil {
		emit(fmt.Sprintf("transaction state missing for tx %d", tx.ID), tx)

		return nil
	}
	if expected == nil {
		emit(fmt.Sprintf("unexpected transaction in live store for tx %d (no matching log)", tx.ID), tx)

		return nil
	}
	record, err := transactionrecord.DecodeSplit(*actual)
	if err != nil {
		emit(fmt.Sprintf("invalid split transaction header for tx %d: %v", tx.ID, err), tx)

		return nil
	}
	derived, _, err := decodeReplayTransaction(key, *expected)
	if err != nil {
		return err
	}
	actualPostings, inlinePostings := record.State.GetPostings(), derived.GetPostings()
	record.State.Postings, derived.Postings = nil, nil
	baseMatches := proto.Equal(record.State, derived)
	metadataMatches, err := metadata.equalSplitMetadata(ctx, primary, key, record)
	if err != nil {
		if !errors.Is(err, transactionrecord.ErrInvalidFields) {
			return fmt.Errorf("checking metadata for tx %d: %w", tx.ID, err)
		}
		emit(fmt.Sprintf("checking metadata for tx %d: %v", tx.ID, err), tx)

		return nil
	}
	postingsMatch, err := postings.equalPostings(ctx, key, actualPostings, inlinePostings)
	if err != nil {
		return err
	}
	if !baseMatches || !metadataMatches || !postingsMatch {
		emit(fmt.Sprintf("transaction state mismatch for tx %d: stored fields differ from replay", tx.ID), tx)
	}

	return nil
}

type primaryTransactionFields struct {
	rows  *primaryScan
	valid bool
}

func (s *transactionFieldScan) equalSplitMetadata(ctx context.Context, primary *primaryTransactionFields, txKey []byte, record transactionrecord.Record) (bool, error) {
	prefix := transactionMetadataPrefix(txKey)
	if s.valid && bytes.Compare(s.rows.Key(), prefix) < 0 {
		s.valid = s.rows.SeekGE(prefix)
	}
	same := true
	actualPrefix := transactionrecord.FieldPrefix(txKey)
	if primary.valid && bytes.Compare(primary.rows.Key(), actualPrefix) < 0 {
		primary.valid = primary.rows.SeekGE(actualPrefix)
	}
	valid, err := record.VisitFieldRows(ctx, primary.rows, primary.valid, actualPrefix, func(name string, actual *commonpb.MetadataValue) error {
		for s.valid && bytes.HasPrefix(s.rows.Key(), prefix) {
			order := bytes.Compare(s.rows.Key()[len(prefix):], []byte(name))
			if order > 0 {
				break
			}
			if order < 0 {
				same = false
				s.valid = s.rows.Next()

				continue
			}
			raw, err := s.rows.ValueAndErr()
			if err != nil {
				return err
			}
			var expected commonpb.MetadataValue
			if err := expected.UnmarshalVT(raw); err != nil {
				return err
			}
			same = same && proto.Equal(actual, &expected)
			s.valid = s.rows.Next()

			return s.rows.Error()
		}
		same = false

		return s.rows.Error()
	})
	primary.valid = valid
	if err != nil {
		return false, err
	}

	return same && (!s.valid || !bytes.HasPrefix(s.rows.Key(), prefix)), s.rows.Error()
}

// Primary fields are authoritative projections only when their physical owner
// exists. Check every owner, including one whose transaction never appeared.
func verifyTransactionFieldOwners(ctx context.Context, reader dal.PebbleReader, split bool, emit emitTransactionMismatch) (retErr error) {
	prefix := transactionrecord.FieldZone()
	rows, err := openPrimaryScan(reader, prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for valid := rows.First(); valid; {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, _, err := transactionrecord.ParseFieldKey(rows.Key())
		if err != nil {
			emit(fmt.Sprintf("malformed transaction metadata key %x", rows.Key()), domain.TransactionKey{})
			valid = rows.Next()

			continue
		}
		record, err := transactionrecord.ReadHeader(reader, key)
		if err != nil {
			return fmt.Errorf("reading owner of transaction metadata %x: %w", key, err)
		}
		if !split || !record.Split {
			var tx domain.TransactionKey
			if err := tx.Unmarshal(key); err != nil {
				return err
			}
			emit(fmt.Sprintf("transaction metadata for tx %d has no split owner", tx.ID), tx)
		}
		// Once the canonical owner is known, every remaining key under
		// its prefix has a valid owner. The field join validates values.
		valid = rows.SeekGE(dal.PrefixUpperBound(transactionrecord.FieldPrefix(key)))
	}

	return rows.Error()
}
