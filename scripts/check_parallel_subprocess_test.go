package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParallelSubprocessRejectsParallelSpawningTests(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		source string
	}{
		{"exec.Command", `package p
import ("os/exec"; "testing")
func TestSpawn(t *testing.T) {
	t.Parallel()
	_ = exec.Command("true").Run()
}`},
		{"spawn inside a subtest", `package p
import ("os/exec"; "testing")
func TestSpawn(tt *testing.T) {
	tt.Parallel()
	tt.Run("child", func(t *testing.T) { _ = exec.CommandContext(t.Context(), "true").Run() })
}`},
		{"aliased os.StartProcess", `package p
import (sys "os"; "testing")
func TestSpawn(t *testing.T) {
	t.Parallel()
	_, _ = sys.StartProcess("/bin/true", nil, &sys.ProcAttr{})
}`},
		{"syscall.ForkExec", `package p
import ("syscall"; "testing")
func TestSpawn(t *testing.T) {
	t.Parallel()
	_, _ = syscall.ForkExec("/bin/true", nil, nil)
}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			findings, err := checkParallelSubprocessTests("internal/p/p_test.go", []byte(tc.source))
			require.NoError(t, err)
			require.Len(t, findings, 1)
			require.Equal(t, parallelSubprocessMessage, findings[0].message)
			require.Equal(t, 4, findings[0].line)
		})
	}
}

func TestParallelSubprocessAcceptsSequentialSpawningTests(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		path   string
		source string
	}{
		{"parallel subtests of a sequential test", "cmd/p/p_test.go", `package p
import ("os/exec"; "testing")
func TestSpawn(t *testing.T) {
	t.Run("child", func(t *testing.T) {
		t.Parallel()
		_ = exec.Command("true").Run()
	})
}`},
		{"parallel test that does not spawn", "cmd/p/p_test.go", `package p
import ("os/exec"; "testing")
func TestNoSpawn(t *testing.T) { t.Parallel() }
func TestSpawn(t *testing.T) { _ = exec.Command("true").Run() }`},
		{"local variable shadowing exec", "pkg/p/p_test.go", `package p
import ("os/exec"; "testing")
type runner struct{}
func (runner) Command(string) error { return nil }
var _ = exec.ErrNotFound
func TestNoSpawn(t *testing.T) {
	t.Parallel()
	exec := runner{}
	_ = exec.Command("true")
}`},
		{"out of scope", "scripts/p/p_test.go", `package p
import ("os/exec"; "testing")
func TestSpawn(t *testing.T) {
	t.Parallel()
	_ = exec.Command("true").Run()
}`},
		{"not a test file", "internal/p/p.go", `package p
import ("os/exec"; "testing")
func TestSpawn(t *testing.T) {
	t.Parallel()
	_ = exec.Command("true").Run()
}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			findings, err := checkParallelSubprocessTests(tc.path, []byte(tc.source))
			require.NoError(t, err)
			require.Empty(t, findings)
		})
	}
}
