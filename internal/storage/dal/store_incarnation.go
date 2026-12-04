package dal

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// StoreIncarnation identifies the local Pebble file-number namespace. It is
// outside live/ and checkpoints, so a copied checkpoint cannot give another
// node the source node's SST identity. A restart keeps the same incarnation.
func (s *Store) StoreIncarnation() (string, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	s.incarnationMu.Lock()
	defer s.incarnationMu.Unlock()

	path := filepath.Join(s.dataDir, "STORE_INCARNATION")
	data, err := os.ReadFile(path) // #nosec G304 -- The path is a fixed filename under the server-configured data directory.
	if err == nil {
		value := strings.TrimSpace(string(data))
		decoded, decodeErr := hex.DecodeString(value)
		if decodeErr != nil || len(decoded) != 32 {
			return "", fmt.Errorf("invalid store incarnation at %s", path)
		}

		return value, nil
	}
	if !os.IsNotExist(err) {
		return "", fmt.Errorf("reading store incarnation: %w", err)
	}

	return s.rotateStoreIncarnation()
}

// rotateStoreIncarnation is called with dbMu held exclusively during a
// checkpoint restore, or with incarnationMu held for first use. Invalidating
// on a failed restore is harmless: it forces a full SST rehash next time.
func (s *Store) rotateStoreIncarnation() (string, error) {
	var id [32]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("generating store incarnation: %w", err)
	}
	value := hex.EncodeToString(id[:])
	tmp, err := os.CreateTemp(s.dataDir, ".store-incarnation-*")
	if err != nil {
		return "", fmt.Errorf("creating store incarnation: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.WriteString(value + "\n"); err != nil {
		_ = tmp.Close()

		return "", fmt.Errorf("writing store incarnation: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()

		return "", fmt.Errorf("syncing store incarnation: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("closing store incarnation: %w", err)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(s.dataDir, "STORE_INCARNATION")); err != nil {
		return "", fmt.Errorf("publishing store incarnation: %w", err)
	}
	dir, err := os.Open(s.dataDir)
	if err != nil {
		return "", fmt.Errorf("opening store directory for sync: %w", err)
	}
	defer func() { _ = dir.Close() }()
	if err := dir.Sync(); err != nil {
		return "", fmt.Errorf("syncing store directory: %w", err)
	}

	return value, nil
}
