package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

const walTestMain = `package p
import ("os"; "testing"; "github.com/formancehq/ledger/v3/internal/storage/wal/waltest")
func TestMain(m *testing.M) {
	waltest.UseSmallSegments()
	os.Exit(m.Run())
}`

func TestParallelSubprocessRejectsParallelSpawningTestsInWALBinaries(t *testing.T) {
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
		{"Parallel in a closure invoked in place", `package p
import ("os/exec"; "testing")
func TestSpawn(t *testing.T) {
	func() { t.Parallel() }()
	_ = exec.Command("true").Run()
}`},
		{"aliased testing", `package p
import ("os/exec"; tst "testing")
func TestSpawn(t *tst.T) {
	t.Parallel()
	_ = exec.Command("true").Run()
}`},
		{"dot-imported testing", `package p
import ("os/exec"; . "testing")
func TestSpawn(t *T) {
	t.Parallel()
	_ = exec.Command("true").Run()
}`},
		{"raw string import path", "package p\nimport (`os/exec`; \"testing\")\nfunc TestSpawn(t *testing.T) {\n\tt.Parallel()\n\t_ = exec.Command(\"true\").Run()\n}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			findings, err := checkParallelSubprocessIn(map[string][]byte{
				"internal/p/testmain_test.go": []byte(walTestMain),
				"internal/p/p_test.go":        []byte(tc.source),
			})
			require.NoError(t, err)
			require.Len(t, findings, 1)
			require.Equal(t, "internal/p/p_test.go", findings[0].path)
			require.Equal(t, parallelSubprocessMessage, findings[0].message)
			require.Equal(t, 4, findings[0].line)
		})
	}
}

func TestParallelSubprocessAcceptsOtherTests(t *testing.T) {
	t.Parallel()

	parallelSpawn := `package p
import ("os/exec"; "testing")
func TestSpawn(t *testing.T) {
	t.Parallel()
	_ = exec.Command("true").Run()
}`
	for _, tc := range []struct {
		name    string
		sources map[string]string
	}{
		{"parallel subtests of a sequential test", map[string]string{
			"cmd/p/testmain_test.go": walTestMain,
			"cmd/p/p_test.go": `package p
import ("os/exec"; "testing")
func TestSpawn(t *testing.T) {
	t.Run("child", func(t *testing.T) {
		t.Parallel()
		_ = exec.Command("true").Run()
	})
}`,
		}},
		{"parallel test that does not spawn", map[string]string{
			"cmd/p/testmain_test.go": walTestMain,
			"cmd/p/p_test.go": `package p
import ("os/exec"; "testing")
func TestNoSpawn(t *testing.T) { t.Parallel() }
func TestSpawn(t *testing.T) { _ = exec.Command("true").Run() }`,
		}},
		{"local variable shadowing exec", map[string]string{
			"pkg/p/testmain_test.go": walTestMain,
			"pkg/p/p_test.go": `package p
import ("os/exec"; "testing")
type runner struct{}
func (runner) Command(string) error { return nil }
var _ = exec.ErrNotFound
func TestNoSpawn(t *testing.T) {
	t.Parallel()
	exec := runner{}
	_ = exec.Command("true")
}`,
		}},
		{"Parallel on a variable shadowing the test parameter", map[string]string{
			"cmd/p/testmain_test.go": walTestMain,
			"cmd/p/p_test.go": `package p
import ("os/exec"; "testing")
var other *testing.T
func TestSpawn(t *testing.T) {
	_ = exec.Command("true").Run()
	{
		t := other
		t.Parallel()
	}
}`,
		}},
		{"binary without a WAL TestMain", map[string]string{
			"internal/p/p_test.go": parallelSpawn,
		}},
		{"WAL TestMain in another package", map[string]string{
			"internal/q/testmain_test.go": walTestMain,
			"internal/p/p_test.go":        parallelSpawn,
		}},
		{"UseSmallSegments outside TestMain", map[string]string{
			"internal/p/segments_test.go": `package p
import ("testing"; "github.com/formancehq/ledger/v3/internal/storage/wal/waltest")
func TestSegments(t *testing.T) { waltest.UseSmallSegments() }`,
			"internal/p/p_test.go": parallelSpawn,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			sources := map[string][]byte{}
			for path, source := range tc.sources {
				sources[path] = []byte(source)
			}
			findings, err := checkParallelSubprocessIn(sources)
			require.NoError(t, err)
			require.Empty(t, findings)
		})
	}
}
