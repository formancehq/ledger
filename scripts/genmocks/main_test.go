package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWriteIfChangedPreservesMtimeWhenIdentical(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	dest := filepath.Join(dir, "mock_generated.go")
	content := []byte("package sample\n\n// generated\n")

	require.NoError(t, os.WriteFile(dest, content, 0o600))
	oldTime := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	require.NoError(t, os.Chtimes(dest, oldTime, oldTime))

	require.NoError(t, writeIfChanged(dest, content))

	info, err := os.Stat(dest)
	require.NoError(t, err)
	require.True(t, info.ModTime().Equal(oldTime), "unchanged file mtime must be preserved")

	updated := []byte("package sample\n\n// changed\n")
	require.NoError(t, writeIfChanged(dest, updated))

	got, err := os.ReadFile(dest)
	require.NoError(t, err)
	require.Equal(t, updated, got)
	info, err = os.Stat(dest)
	require.NoError(t, err)
	require.False(t, info.ModTime().Equal(oldTime), "modified file mtime must advance")
}

func TestRemoveOrphansDeletesOnlyStaleGeneratedFiles(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	keep := filepath.Join(root, "pkg", "keep_generated.go")
	orphan := filepath.Join(root, "pkg", "stale_generated_test.go")
	regular := filepath.Join(root, "pkg", "regular.go")
	require.NoError(t, os.MkdirAll(filepath.Dir(keep), 0o750))
	for _, p := range []string{keep, orphan, regular} {
		require.NoError(t, os.WriteFile(p, []byte("package pkg\n"), 0o600))
	}

	expected := map[string]struct{}{filepath.Clean(keep): {}}
	require.NoError(t, removeOrphans(root, expected))

	require.FileExists(t, keep)
	require.FileExists(t, regular)
	require.NoFileExists(t, orphan)
}

func TestExtractAndReplaceDestination(t *testing.T) {
	t.Parallel()

	argsEq := []string{"-typed", "-destination=out_generated.go", "-package=foo"}
	require.Equal(t, "out_generated.go", extractDestination(argsEq))
	require.Equal(t, []string{"-typed", "-destination=/tmp/a.go", "-package=foo"}, replaceDestination(argsEq, "/tmp/a.go"))

	argsSep := []string{"-typed", "-destination", "sub/out_generated.go", "-package", "foo"}
	require.Equal(t, "sub/out_generated.go", extractDestination(argsSep))
	require.Equal(t, []string{"-typed", "-destination", "/tmp/b.go", "-package", "foo"}, replaceDestination(argsSep, "/tmp/b.go"))
}
