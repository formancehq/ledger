package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	backupinfra "github.com/formancehq/ledger/v3/internal/infra/backup"
)

// The prepared manifest is stored outside Raft. Its digest and exact size
// bind the committed reference to the bytes used for publication and recovery.
// The limit bounds memory used to decode a remote manifest, independently of
// the 64 MiB Raft transport frame.
const maxPreparedManifestSize int64 = 1 << 30

var errInvalidPreparedManifest = errors.New("invalid prepared manifest")

func preparedManifestKey(bucketID string, digest []byte) string {
	return fmt.Sprintf("%s/remote-jobs/manifest-%s.json", bucketID, hex.EncodeToString(digest))
}

func preparedManifestIdentity(bucketID, key string, digest []byte, size int64) error {
	if len(digest) != sha256.Size || size <= 0 || size > maxPreparedManifestSize || key != preparedManifestKey(bucketID, digest) {
		return fmt.Errorf("%w reference", errInvalidPreparedManifest)
	}

	return nil
}

func storePreparedManifest(ctx context.Context, storage backupinfra.Storage, bucketID string, data []byte) (string, []byte, int64, error) {
	if len(data) == 0 || int64(len(data)) > maxPreparedManifestSize {
		return "", nil, 0, errors.New("prepared manifest exceeds 1 GiB limit")
	}
	digest := sha256.Sum256(data)
	key := preparedManifestKey(bucketID, digest[:])
	if err := storage.PutFile(ctx, key, bytes.NewReader(data), int64(len(data))); err != nil {
		return "", nil, 0, fmt.Errorf("store prepared manifest: %w", err)
	}

	return key, digest[:], int64(len(data)), nil
}

func readPreparedManifest(ctx context.Context, storage backupinfra.Storage, bucketID, key string, digest []byte, size int64) ([]byte, error) {
	if err := preparedManifestIdentity(bucketID, key, digest, size); err != nil {
		return nil, err
	}
	reader, err := storage.GetFile(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("read prepared manifest: %w", err)
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(io.LimitReader(reader, size+1))
	if err != nil {
		return nil, fmt.Errorf("read prepared manifest body: %w", err)
	}
	actual := sha256.Sum256(data)
	if int64(len(data)) != size || !bytes.Equal(actual[:], digest) {
		return nil, fmt.Errorf("%w size or SHA-256 mismatch", errInvalidPreparedManifest)
	}

	return data, nil
}
