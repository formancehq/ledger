package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestValidateCheckpointOnlyManifest(t *testing.T) {
	t.Parallel()
	checkpoint := &CheckpointManifest{Files: map[string]CheckpointFile{"CURRENT": {Size: 1, Key: "bucket/data/checkpoint.hash"}}}
	for _, tc := range []struct {
		name     string
		manifest Manifest
		want     string
	}{
		{name: "checkpoint", manifest: Manifest{FormatVersion: CurrentManifestFormatVersion, Checkpoint: checkpoint}},
		{name: "old checkpoint", manifest: Manifest{Checkpoint: checkpoint}, want: "unsupported backup manifest format"},
		{name: "exports", manifest: Manifest{FormatVersion: CurrentManifestFormatVersion, Checkpoint: checkpoint, Exports: []byte(`[{"type":"log"}]`)}, want: "incremental backup manifests"},
		{name: "policy", manifest: Manifest{FormatVersion: CurrentManifestFormatVersion, Checkpoint: checkpoint, ClusterPolicy: []byte(`{}`)}, want: "incremental backup manifests"},
		{name: "missing checkpoint", manifest: Manifest{FormatVersion: CurrentManifestFormatVersion}, want: "no checkpoint files"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateCheckpointOnlyManifest(&tc.manifest)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
}

// A manifest with an invalid checkpoint file entry must fail closed.
func TestReadManifest_InvalidFileEntryReturnsError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	storage := NewMockStorage(ctrl)

	invalid := `{"formatVersion":1,"checkpoint":{"timestamp":"t","lastAppliedIndex":1,"lastLogSequence":1,"lastAuditSequence":1,"files":{"000001.sst":123}}}`
	storage.EXPECT().GetFile(gomock.Any(), "k").
		Return(io.NopCloser(bytes.NewReader([]byte(invalid))), nil)

	m, err := ReadManifest(context.Background(), storage, "k")
	require.Nil(t, m)
	require.ErrorContains(t, err, "decoding manifest")
}

// TestReadManifest_CurrentFormatDecodes verifies the filename→{size,key} shape.
func TestReadManifest_CurrentFormatDecodes(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	storage := NewMockStorage(ctrl)

	current := `{"formatVersion":2,"checkpoint":{"timestamp":"t","lastAppliedIndex":1,"lastLogSequence":1,"lastAuditSequence":1,"files":{"000001.sst":{"size":123,"key":"b/data/000001.sst.abc"}}}}`
	storage.EXPECT().GetFile(gomock.Any(), "k").
		Return(io.NopCloser(bytes.NewReader([]byte(current))), nil)

	m, err := ReadManifest(context.Background(), storage, "k")
	require.NoError(t, err)
	require.NotNil(t, m.Checkpoint)
	require.Equal(t, "b/data/000001.sst.abc", m.Checkpoint.Files["000001.sst"].Key)
	require.EqualValues(t, 123, m.Checkpoint.Files["000001.sst"].Size)
}

func TestReadManifestOrEmpty_NotFoundReturnsEmpty(t *testing.T) {
	t.Parallel()

	// A genuine not-found (wrapped, as real backends do) is the only case that
	// should start fresh.
	ctrl := gomock.NewController(t)
	storage := NewMockStorage(ctrl)
	storage.EXPECT().GetFile(gomock.Any(), "k").
		Return(nil, fmt.Errorf("s3 GetObject k: %w", ErrFileNotFound))

	m, err := ReadManifestOrEmpty(context.Background(), logging.Testing(), storage, "k")
	require.NoError(t, err)
	require.NotNil(t, m)
	require.Nil(t, m.Checkpoint)
}

func TestDecodeManifestRejectsOldFormat(t *testing.T) {
	t.Parallel()
	_, err := DecodeManifest([]byte(`{"checkpoint":{"files":{"CURRENT":{"size":1,"key":"b/data/CURRENT.hash"}}}}`))
	require.ErrorContains(t, err, "unsupported backup manifest format version 0")
	_, err = DecodeManifest([]byte(`{"formatVersion":1,"checkpoint":{"files":{"CURRENT":{"size":1,"key":"b/data/CURRENT.hash"}}},"exports":[]}`))
	require.ErrorContains(t, err, "unsupported backup manifest format version 1")
}

func TestReadManifestOrEmpty_CorruptManifestReturnsError(t *testing.T) {
	t.Parallel()

	// A corrupt/undecodable manifest must not be masked as an empty manifest;
	// doing so would discard the published checkpoint inventory.
	ctrl := gomock.NewController(t)
	storage := NewMockStorage(ctrl)
	storage.EXPECT().GetFile(gomock.Any(), "k").
		Return(io.NopCloser(bytes.NewReader([]byte("{ this is not valid json"))), nil)

	m, err := ReadManifestOrEmpty(context.Background(), logging.Testing(), storage, "k")
	require.Error(t, err)
	require.Nil(t, m)
	require.NotErrorIs(t, err, ErrFileNotFound)
}

func TestReadManifestOrEmpty_GenericErrorReturnsError(t *testing.T) {
	t.Parallel()

	// A transient storage/permission/network error must surface, not start fresh.
	ctrl := gomock.NewController(t)
	storage := NewMockStorage(ctrl)
	storage.EXPECT().GetFile(gomock.Any(), "k").
		Return(nil, errors.New("connection reset by peer"))

	m, err := ReadManifestOrEmpty(context.Background(), logging.Testing(), storage, "k")
	require.Error(t, err)
	require.Nil(t, m)
}
