package query

import (
	"context"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// SigningKeyEntry holds a signing key's algorithm, public key and optional parent.
type SigningKeyEntry struct {
	Algorithm   signaturepb.Algorithm
	PublicKey   []byte
	ParentKeyID string
}

// MalformedSigningKeyRow describes an undecodable signing-key row. The normal
// writer never produces one; it indicates corruption, tampering or a partial write.
//
// The rows are skipped rather than fatal: this decode runs on the boot path
// (state.Recovery), and panicking there crash-loops every replica because the
// row is Raft-replicated. They are returned so recovery can log them loudly and
// the checker can surface them as integrity events, instead of a key silently
// disappearing from the trusted set. Mirrors MalformedReversionRow.
type MalformedSigningKeyRow struct {
	KeyID       string
	Key         []byte
	ValueLength int
	Reason      string
}

// ReadSigningKeys loads all signing keys from the given reader.
// Returns a map of keyID → SigningKeyEntry.
// Rows identify their algorithm and lengths explicitly. Undecodable rows are
// skipped and reported in malformed.
func ReadSigningKeys(reader dal.PebbleReader) (map[string]SigningKeyEntry, []MalformedSigningKeyRow, error) {
	lowerBound := dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketSigningKey)
	upperBound := dal.PrefixUpperBound(dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketSigningKey))

	iter, err := dal.NewBoundedIter(reader, lowerBound, upperBound)
	if err != nil {
		return nil, nil, fmt.Errorf("creating iterator for signing keys: %w", err)
	}

	defer func() { _ = iter.Close() }()

	keys := make(map[string]SigningKeyEntry)

	var malformed []MalformedSigningKeyRow

	for iter.First(); iter.Valid(); iter.Next() {
		// Key format: [BucketZoneSettings(1)][SubBucketSigningKey(1)][keyID(variable)]
		key := dal.StripBucketPrefix(iter.Key())
		keyID := string(key[2:]) // skip the zone + sub prefix bytes

		value, err := iter.ValueAndErr()
		if err != nil {
			return nil, nil, fmt.Errorf("reading signing key value: %w", err)
		}

		publicKey, parentKeyID, err := keystore.DecodeSigningKeyRow(value)
		if err != nil {
			malformed = append(malformed, MalformedSigningKeyRow{
				KeyID:       keyID,
				Key:         append([]byte(nil), key...),
				ValueLength: len(value),
				Reason:      err.Error(),
			})

			continue
		}

		keys[keyID] = SigningKeyEntry{
			Algorithm:   publicKey.Algorithm,
			PublicKey:   publicKey.Bytes,
			ParentKeyID: parentKeyID,
		}
	}
	if err := iter.Error(); err != nil {
		return nil, nil, fmt.Errorf("iterating signing keys: %w", err)
	}

	return keys, malformed, nil
}

// ReadSigningKeysCursor returns a cursor over all registered signing keys.
// The number of keys is always small, so we load them all and use a slice cursor.
func ReadSigningKeysCursor(ctx context.Context, reader dal.PebbleReader) (cursor.Cursor[*commonpb.SigningKey], error) {
	_, span := queryTracer.Start(ctx, "query.list_signing_keys")
	defer span.End()

	// Malformed rows are intentionally dropped here: this cursor feeds
	// ListSigningKeys, which has no channel for integrity events. Recovery logs
	// them and the checker reports them as SIGNING_KEY_MISMATCH.
	keys, _, err := ReadSigningKeys(reader)
	if err != nil {
		return nil, err
	}

	items := make([]*commonpb.SigningKey, 0, len(keys))
	for keyID, entry := range keys {
		items = append(items, &commonpb.SigningKey{
			Algorithm:   entry.Algorithm,
			KeyId:       keyID,
			PublicKey:   entry.PublicKey,
			ParentKeyId: entry.ParentKeyID,
		})
	}

	return cursor.NewSliceCursor(items), nil
}

// ReadSigningConfig loads the require-signatures flag from the given reader.
// Returns false if the config key does not exist.
func ReadSigningConfig(reader dal.PebbleGetter) (bool, error) {
	v, err := dal.ReadBool(reader, dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketSigningConfig))
	if err != nil {
		return false, fmt.Errorf("loading signing config: %w", err)
	}

	return v, nil
}
