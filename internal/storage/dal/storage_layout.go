package dal

import (
	"errors"
	"fmt"
)

// StorageLayout describes the physical business rows in a checkpoint. Unlike
// the boot validation anchor, the layout survives a change of cluster identity.
type StorageLayout byte

const (
	LegacyStorageLayout     StorageLayout = 0 // no publication row
	FragmentedStorageLayout StorageLayout = 1
)

// ReadStorageLayout rejects unpublished conversions and unknown formats.
// Callers reading multiple rows must use a pinned or quiescent reader.
func ReadStorageLayout(reader PebbleGetter) (StorageLayout, error) {
	progress, err := GetValue(reader, []byte{ZoneGlobal, SubGlobFragmentedStorageMigration})
	if err != nil {
		return LegacyStorageLayout, fmt.Errorf("reading storage layout progress: %w", err)
	}
	if progress != nil {
		return LegacyStorageLayout, errors.New("fragmented storage migration is still in progress")
	}
	raw, err := GetValue(reader, []byte{ZoneGlobal, SubGlobStorageLayout})
	if err != nil {
		return LegacyStorageLayout, fmt.Errorf("reading published storage layout: %w", err)
	}
	if raw == nil {
		return LegacyStorageLayout, nil
	}
	if len(raw) != 1 || StorageLayout(raw[0]) != FragmentedStorageLayout {
		return LegacyStorageLayout, errors.New("unknown published storage layout")
	}

	return FragmentedStorageLayout, nil
}

// PublishFragmentedStorage stages the layout marker and clears the migration
// barrier in the same commit. Call only when all physical rows are compatible.
func (b *WriteSession) PublishFragmentedStorage() error {
	if err := b.SetBytes([]byte{ZoneGlobal, SubGlobStorageLayout}, []byte{byte(FragmentedStorageLayout)}); err != nil {
		return err
	}

	return b.DeleteKey([]byte{ZoneGlobal, SubGlobFragmentedStorageMigration})
}
