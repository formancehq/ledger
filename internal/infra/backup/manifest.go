package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Manifest describes the published checkpoint.
type Manifest struct {
	FormatVersion uint32              `json:"formatVersion"`
	Checkpoint    *CheckpointManifest `json:"checkpoint"`

	// ExecutorNodeID is an affinity hint; a publication fence may omit it.
	ExecutorNodeID uint64 `json:"executorNodeId,omitempty"`
	// PublicationFence changes the ETag of an otherwise unchanged manifest
	// when a successor leader aborts an in-flight publisher after failover.
	PublicationFence string `json:"publicationFence,omitempty"`
}

const CurrentManifestFormatVersion uint32 = 2

func (manifest Manifest) MarshalJSON() ([]byte, error) {
	type wire Manifest
	manifest.FormatVersion = CurrentManifestFormatVersion

	return json.Marshal(wire(manifest))
}

// CheckpointManifest describes a full Pebble checkpoint upload.
type CheckpointManifest struct {
	Timestamp         string                    `json:"timestamp"`
	LastAppliedIndex  uint64                    `json:"lastAppliedIndex"`
	LastLogSequence   uint64                    `json:"lastLogSequence"`
	LastAuditSequence uint64                    `json:"lastAuditSequence"`
	Files             map[string]CheckpointFile `json:"files"` // local filename → stored object
	ReadIndex         *ReadIndexManifest        `json:"readIndex,omitempty"`
}

// ReadIndexVersion identifies the portable seed format understood by this release.
const ReadIndexVersion = 1

// ReadIndexManifest is an optional physical index captured before the primary.
// Each store has its own local names; both reference immutable objects in data/.
// Released primary-only manifests omit this field.
type ReadIndexManifest struct {
	Version         uint32                    `json:"version"`
	InventorySHA256 string                    `json:"inventorySHA256"` // binds this v1 inventory to its paired primary
	Files           map[string]CheckpointFile `json:"files"`
	unknown         json.RawMessage
}

// MarshalJSON preserves a future seed when a successor fences an existing
// publication without replacing its recovery point.
func (m ReadIndexManifest) MarshalJSON() ([]byte, error) {
	if m.unknown != nil {
		return m.unknown, nil
	}
	type v1 ReadIndexManifest

	return json.Marshal(v1(m))
}

// UnmarshalJSON interprets only the version discriminator until the reader
// knows the seed format. A future inventory need not use v1's file map.
func (m *ReadIndexManifest) UnmarshalJSON(data []byte) error {
	var header struct {
		Version uint32 `json:"version"`
	}
	if err := json.Unmarshal(data, &header); err != nil {
		return err
	}
	if header.Version == 0 {
		return errors.New("read index requires a nonzero version")
	}
	if header.Version != ReadIndexVersion {
		*m = ReadIndexManifest{Version: header.Version, unknown: bytes.Clone(data)}

		return nil
	}
	type v1 ReadIndexManifest
	var decoded v1
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return err
	}
	*m = ReadIndexManifest(decoded)

	return nil
}

// CheckpointFile records where one checkpoint file lives on storage and its
// size. The storage Key is content-addressed (it embeds a hash of the file
// bytes), so a file whose content changes between checkpoints — most notably
// Pebble's MANIFEST-NNNNNN, which keeps the same local name but grows — is
// uploaded under a NEW key rather than overwriting the object the currently
// published manifest still references. This makes every object a published
// manifest points at immutable: a crash between upload and the manifest swap
// can never corrupt the previous backup (EN-1055). Identical content across
// checkpoints yields the same Key, so unchanged SSTs are naturally deduped and
// skipped on re-upload.
type CheckpointFile struct {
	Size int64  `json:"size"`
	Key  string `json:"key"`
}

// ErrCheckpointFileCorrupted is returned by CheckpointFile.CopyVerified when
// the downloaded bytes do not match the manifest entry.
var ErrCheckpointFileCorrupted = errors.New("checkpoint file does not match its manifest entry")

// CopyVerified streams src into dst and checks the bytes against the entry:
// exactly Size bytes whose sha256 equals the hash CheckpointFileKey embedded in
// Key. It reads at most Size+1 bytes, so an oversized object is rejected
// without being copied in full. On a mismatch dst holds partial or wrong bytes;
// the caller must discard it. It returns the number of bytes written to dst.
//
// This detects an object that was damaged or replaced on storage. It does not
// authenticate the manifest itself: a manifest rewritten together with its
// objects passes.
func (cf CheckpointFile) CopyVerified(dst io.Writer, src io.Reader) (int64, error) {
	want, ok := checkpointKeyHash(cf.Key)
	if !ok {
		return 0, fmt.Errorf("%w: key %q carries no sha256", ErrCheckpointFileCorrupted, cf.Key)
	}

	if cf.Size < 0 {
		return 0, fmt.Errorf("%w: negative size %d", ErrCheckpointFileCorrupted, cf.Size)
	}

	h := sha256.New()

	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(src, cf.Size+1))
	if err != nil {
		return n, err
	}

	if n > cf.Size {
		return n, fmt.Errorf("%w: size mismatch: object is larger than %d bytes", ErrCheckpointFileCorrupted, cf.Size)
	}

	if n < cf.Size {
		return n, fmt.Errorf("%w: size mismatch: got %d bytes, want %d", ErrCheckpointFileCorrupted, n, cf.Size)
	}

	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return n, fmt.Errorf("%w: sha256 mismatch: got %s, want %s", ErrCheckpointFileCorrupted, got, want)
	}

	return n, nil
}

// ReadManifest reads and decodes a manifest from storage.
func ReadManifest(ctx context.Context, storage Storage, key string) (*Manifest, error) {
	reader, err := storage.GetFile(ctx, key)
	if err != nil {
		return nil, err
	}

	defer func() { _ = reader.Close() }()

	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("reading manifest: %w", err)
	}

	return DecodeManifest(data)
}

// DecodeManifest decodes both inventories, including the read-index version.
func DecodeManifest(data []byte) (*Manifest, error) {
	return DecodeManifestForRestore(data, false)
}

// DecodeManifestForRestore leaves the extension opaque on explicit rebuild.
// Keep the exact same strict decoder for the envelope and primary in both modes.
func DecodeManifestForRestore(data []byte, rebuildReadIndex bool) (*Manifest, error) {
	var wire struct {
		Manifest

		Checkpoint *struct {
			CheckpointManifest

			ReadIndex json.RawMessage `json:"readIndex"`
		} `json:"checkpoint"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return nil, fmt.Errorf("decoding manifest: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("decoding manifest: trailing data: %w", err)
	}
	manifest := wire.Manifest
	if manifest.FormatVersion != CurrentManifestFormatVersion {
		return nil, fmt.Errorf("unsupported backup manifest format version %d", manifest.FormatVersion)
	}

	if cp := wire.Checkpoint; cp != nil {
		manifest.Checkpoint = &cp.CheckpointManifest
		if !rebuildReadIndex && cp.ReadIndex != nil {
			var seed ReadIndexManifest
			if err := json.Unmarshal(cp.ReadIndex, &seed); err != nil {
				return nil, fmt.Errorf("decoding manifest read index: %w", err)
			}
			manifest.Checkpoint.ReadIndex = &seed
		}
	}

	return &manifest, nil
}

// ValidateCheckpointOnlyManifest checks that a current-format manifest has a
// usable checkpoint before creating or activating staging state.
func ValidateCheckpointOnlyManifest(manifest *Manifest) error {
	if manifest.FormatVersion != CurrentManifestFormatVersion {
		return fmt.Errorf("unsupported backup manifest format %d: require format %d from v3.0.0-rc.7 or later", manifest.FormatVersion, CurrentManifestFormatVersion)
	}
	if manifest.Checkpoint == nil || len(manifest.Checkpoint.Files) == 0 {
		return errors.New("backup manifest contains no checkpoint files")
	}

	return nil
}

// Restore bounds. Both inventories share the byte budget; each Pebble store
// independently owns up to MaxRestoreManifestFiles names.
const (
	MaxRestoreManifestBytes = 32 << 20
	MaxRestoreManifestFiles = 100_000
)

// WriteManifest encodes and writes a manifest to storage. It checks the
// byte budget before publication when the checkpoint contains a read index.
// Primary-only backups keep their existing limits.
func WriteManifest(ctx context.Context, storage Storage, key string, manifest *Manifest) error {
	data, err := marshalManifest(manifest, MaxRestoreManifestFiles, MaxRestoreManifestBytes)
	if err != nil {
		return fmt.Errorf("marshaling manifest: %w", err)
	}

	return storage.PutFile(ctx, key, bytes.NewReader(data), int64(len(data)))
}

// ReadManifestVersioned returns the manifest and the exact object version
// observed with its bytes. A missing manifest has an empty version.
func ReadManifestVersioned(ctx context.Context, storage ConditionalManifestStorage, key string) (*Manifest, string, error) {
	reader, version, err := storage.GetVersionedFile(ctx, key)
	if errors.Is(err, ErrFileNotFound) {
		return &Manifest{}, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, "", fmt.Errorf("reading versioned manifest: %w", err)
	}
	manifest, err := DecodeManifest(data)
	if err != nil {
		return nil, "", err
	}

	return manifest, version, nil
}

// WriteManifestIfVersion is a compare-and-swap of the current restore point.
func WriteManifestIfVersion(ctx context.Context, storage ConditionalManifestStorage, key string, manifest *Manifest, version string) error {
	data, err := marshalManifest(manifest, MaxRestoreManifestFiles, MaxRestoreManifestBytes)
	if err != nil {
		return fmt.Errorf("marshaling manifest: %w", err)
	}

	return storage.PutFileIfVersion(ctx, key, bytes.NewReader(data), int64(len(data)), version)
}

func marshalManifest(manifest *Manifest, maxFiles, maxBytes int) ([]byte, error) {
	if manifest == nil || manifest.Checkpoint == nil || manifest.Checkpoint.ReadIndex == nil {
		return json.MarshalIndent(manifest, "", "  ")
	}
	cp := manifest.Checkpoint
	if len(cp.Files) > maxFiles || len(cp.ReadIndex.Files) > maxFiles {
		return nil, fmt.Errorf("checkpoint inventories have %d primary and %d read index files; restore limit is %d per store", len(cp.Files), len(cp.ReadIndex.Files), maxFiles)
	}
	if cp.ReadIndex.Version == ReadIndexVersion {
		if err := cp.verifyReadIndexBinding(); err != nil {
			return nil, err
		}
	}
	// Compact JSON accommodates both inventories in the restore byte budget.
	data, err := json.Marshal(manifest)
	if err != nil {
		return nil, err
	}
	if len(data) > maxBytes {
		return nil, fmt.Errorf("encoded manifest is %d bytes; restore limit is %d", len(data), maxBytes)
	}

	return data, nil
}

// ManifestKey returns the S3 key for the manifest file.
func ManifestKey(bucketID string) string {
	return bucketID + "/manifest.json"
}

// ReadManifestOrEmpty reads a manifest from storage, returning an empty
// manifest if the file does not exist. Any other error (decode, permission,
// network) is returned rather than masked.
func ReadManifestOrEmpty(ctx context.Context, logger interface{ Infof(string, ...any) }, storage Storage, key string) (*Manifest, error) {
	manifest, err := ReadManifest(ctx, storage, key)
	if errors.Is(err, ErrFileNotFound) {
		logger.Infof("No existing manifest found, starting fresh")

		return &Manifest{}, nil
	}

	if err != nil {
		return nil, fmt.Errorf("reading existing manifest %s: %w", key, err)
	}
	if err := ValidateCheckpointOnlyManifest(manifest); err != nil {
		return nil, fmt.Errorf("existing backup destination %s is incompatible; refusing to replace or prune its objects: %w", key, err)
	}

	return manifest, nil
}
