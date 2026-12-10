package main

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCheckTestifyCallbacks(t *testing.T) {
	t.Parallel()

	const source = `package sample
import (
	a "github.com/stretchr/testify/assert"
	r "github.com/stretchr/testify/require"
)
func TestExample(t *testing.T) {
	r.NoError(t, nil)
	r.Eventually(t, func() bool {
		r.NoError(t, nil)
		return true
	}, wait, tick)
	a.EventuallyWithTf(t, func(collect *a.CollectT) {
		r.NoError(collect, nil)
		attempt := collect
		r.NoError(attempt, nil)
		{
			r.NoError(t, nil)
		}
	}, wait, tick, "attempt %d", 1)
}
`
	const path = "sample_test.go"
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, path, source, 0)
	require.NoError(t, err)

	findings := checkTestifyCallbacks(fileSet, path, file)
	require.Len(t, findings, 2)
	require.Equal(t, 9, findings[0].line, "Eventually must reject a fatal assertion on the enclosing test")
	require.Equal(t, 17, findings[1].line, "EventuallyWithTf must allow collector aliases but reject a captured test")
}

func TestCheckTestifyCallbacksAllowsEnclosingTestCleanup(t *testing.T) {
	t.Parallel()

	const source = `package sample
import (
	test "testing"
	r "github.com/stretchr/testify/require"
)
func TestExample(t *test.T) {
	r.Eventually(t, func() bool {
		t.Cleanup(func() {
			r.NoError(t, resource.Close())
			r.Eventually(t, func() bool {
				r.NoError(t, err) // new polling goroutine
				return true
			}, wait, tick)
		})
		r.NoError(t, err) // original polling goroutine
		return true
	}, wait, tick)
}
`
	const path = "sample_test.go"
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, path, source, 0)
	require.NoError(t, err)

	findings := checkTestifyCallbacks(fileSet, path, file)
	require.Len(t, findings, 2)
	require.Equal(t, 11, findings[0].line, "polling within cleanup still runs in a separate goroutine")
	require.Equal(t, 15, findings[1].line, "registering cleanup must not exempt later assertions in the polling callback")
}

func TestCheckTestifyCallbacksRejectsInlineCleanupOnWrapper(t *testing.T) {
	t.Parallel()

	const source = `package sample
import (
	"testing"
	"github.com/stretchr/testify/require"
)
type inlineCleanup struct{ testing.TB }
func (inlineCleanup) Cleanup(run func()) { run() }
func poll(tb testing.TB) {
	require.Eventually(tb, func() bool {
		tb.Cleanup(func() { require.NoError(tb, err) })
		return true
	}, wait, tick)
}
func TestExample(t *testing.T) { poll(inlineCleanup{t}) }
`
	const path = "sample_test.go"
	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, path, source, 0)
	require.NoError(t, err)

	findings := checkTestifyCallbacks(fileSet, path, file)
	require.Len(t, findings, 1)
	require.Equal(t, 10, findings[0].line, "a wrapper implementing testing.TB can dispatch cleanup inline")
}

func TestCheckFileTestifyCallbacksSkipsDirectoryLinks(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	directoryLink := filepath.Join(dir, "directory_test.go")
	require.NoError(t, os.Symlink(dir, directoryLink))
	findings, err := checkFile(directoryLink, true)
	require.NoError(t, err)
	require.Empty(t, findings)

	const source = `package sample
import "github.com/stretchr/testify/require"
func TestExample(t *testing.T) {
	require.Eventually(t, func() bool {
		require.NoError(t, err)
		return true
	}, wait, tick)
}
`
	file := filepath.Join(dir, "source.go")
	fileLink := filepath.Join(dir, "source_test.go")
	require.NoError(t, os.WriteFile(file, []byte(source), 0o600))
	require.NoError(t, os.Symlink(file, fileLink))
	findings, err = checkFile(fileLink, true)
	require.NoError(t, err)
	require.Len(t, findings, 1)
	require.Equal(t, fileLink, findings[0].path)
	require.Equal(t, 5, findings[0].line)
}
