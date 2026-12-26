package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const restoredMarkerFile = "RESTORED"

// RestoredMarker contains the metadata published when a restore is finalized.
type RestoredMarker struct {
	// LastAppliedIndex is the raft index the restored genesis occupies in the
	// new log — the checkpoint's applied index, or 1 for a genesis checkpoint
	// (PrepareForBackup guarantees >= 1). Bootstrap plants the WAL snapshot at
	// this index so joiners must sync a checkpoint, and refuses a marker
	// carrying 0. The complete checkpoint contains the business state at
	// this applied index; later backups capture a new checkpoint and index.
	LastAppliedIndex     uint64 `json:"lastAppliedIndex"`
	LastAppliedTimestamp uint64 `json:"lastAppliedTimestamp"`
	// StorageSchemaVersion is the checkpoint schema validated before preparation
	// removed the source cluster's configuration.
	StorageSchemaVersion uint32 `json:"storageSchemaVersion"`
	// ReadIndexGeneration binds the prepared secondary directory to this restore.
	ReadIndexGeneration string `json:"readIndexGeneration,omitempty"`
}

// ReadRestoredMarker reads the RESTORED marker file from the data directory.
// Returns nil if the marker does not exist.
func ReadRestoredMarker(dataDir string) (*RestoredMarker, error) {
	markerPath := filepath.Join(dataDir, restoredMarkerFile)

	data, err := os.ReadFile(markerPath) // #nosec G304 -- The fixed marker name is resolved beneath the operator-configured local data directory.
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}

		return nil, fmt.Errorf("reading restored marker: %w", err)
	}

	var marker RestoredMarker
	if err := json.Unmarshal(data, &marker); err != nil {
		return nil, fmt.Errorf("parsing restored marker: %w", err)
	}

	return &marker, nil
}

// WriteRestoredMarker durably publishes the RESTORED marker. Callers must place
// the restored checkpoint before writing the marker, the restore's commit point:
// a marker observed without its checkpoint would make bootstrap plant the
// restore WAL snapshot over whatever store the next boot opens.
// A true result means the rename happened and callers must retain the
// checkpoint even if syncing the directory fails.
func WriteRestoredMarker(dataDir string, marker RestoredMarker) (bool, error) {
	return writeRestoredMarker(dataDir, marker, dal.FsyncDir)
}

func writeRestoredMarker(dataDir string, marker RestoredMarker, syncParent func(string) error) (bool, error) {
	data, err := json.Marshal(marker)
	if err != nil {
		return false, fmt.Errorf("marshaling restored marker: %w", err)
	}

	tmp, err := os.CreateTemp(dataDir, restoredMarkerFile+".tmp-*")
	if err != nil {
		return false, fmt.Errorf("creating restored marker temp file: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }() // Best effort after an error; the file no longer exists after rename.

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()

		return false, fmt.Errorf("writing restored marker temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()

		return false, fmt.Errorf("syncing restored marker temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return false, fmt.Errorf("closing restored marker temp file: %w", err)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dataDir, restoredMarkerFile)); err != nil {
		return false, fmt.Errorf("renaming restored marker into place: %w", err)
	}

	if err := syncParent(dataDir); err != nil {
		return true, fmt.Errorf("syncing published restored marker directory; checkpoint retained: %w", err)
	}

	return true, nil
}

// RemoveRestoredMarker durably removes the RESTORED marker.
func RemoveRestoredMarker(dataDir string) error {
	markerPath := filepath.Join(dataDir, restoredMarkerFile)

	err := os.Remove(markerPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("removing restored marker: %w", err)
	}

	return dal.FsyncDir(dataDir)
}
