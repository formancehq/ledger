//go:build darwin || linux

package cmdutil

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/creack/pty"
	"github.com/pterm/pterm"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"golang.org/x/term"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestRunPagerTerminal(t *testing.T) {
	if mode := os.Getenv("LEDGER_TEST_PAGER_MODE"); mode != "" {
		// stdout is a pipe, but stdin and /dev/tty share a real terminal.
		cmd := &cobra.Command{}
		cmd.SetContext(context.WithValue(t.Context(), contextKeyKeyring{}, emptyKeyring{}))
		AddOutputFlags(cmd)
		calls := 0
		err := RunPager(cmd, PaginationFlags{PageSize: 3, Cursor: "initial", Reverse: true}, false, Pager[string]{Singular: "widget", Plural: "widgets", Title: "Widgets", EmptyHint: "Create a widget.", Fetch: func(ctx context.Context, p PaginationFlags) (grpc.ServerStreamingClient[string], error) {
			calls++
			require.Equal(t, uint32(3), p.PageSize)
			require.True(t, p.Reverse)
			rows := []*string{new("row")}
			next := "second"
			if calls == 1 {
				require.Equal(t, "initial", p.Cursor)
			} else {
				require.Equal(t, 2, calls)
				require.Equal(t, "second", p.Cursor)
				next = ""
				if mode == "empty" {
					rows = nil
				}
			}

			return &pagerTestStream{t: t, ctx: ctx, rows: rows, trailer: metadata.Pairs(NextCursorTrailerKey, next)}, nil
		}, Render: func(_ []*string, page int) error {
			pterm.Printf("RENDER_PAGE_%d\n", page)

			return nil
		}})
		require.NoError(t, err)
		if mode == "decline" {
			require.Equal(t, 1, calls)
		} else {
			require.Equal(t, 2, calls)
		}
		fmt.Println("PAGER_COMPLETE")

		return
	}
	for _, mode := range []string{"next", "empty", "decline"} {
		t.Run(mode, func(t *testing.T) {
			terminal, slave, err := pty.Open()
			require.NoError(t, err)
			initialState, err := term.GetState(int(slave.Fd()))
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunPagerTerminal$", "-test.v") // #nosec G702 -- Re-executes this test binary with a fixed test selector.
			// Re-exec'd tests contribute to the same instrumented coverage run.
			if coverageDir := flag.Lookup("test.gocoverdir"); coverageDir != nil && coverageDir.Value.String() != "" {
				child.Args = append(child.Args, "-test.gocoverdir="+coverageDir.Value.String())
			}
			child.Env = append(os.Environ(), "LEDGER_TEST_PAGER_MODE="+mode)
			child.Stdin = slave
			child.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}
			output, err := child.StdoutPipe()
			require.NoError(t, err)
			child.Stderr = child.Stdout
			require.NoError(t, child.Start())
			var waitErr error
			wait := sync.OnceFunc(func() { waitErr = child.Wait() })
			t.Cleanup(func() { cancel(); _ = terminal.Close(); _ = slave.Close(); _ = output.Close(); wait() })
			chars := make(chan byte)
			go func() {
				defer close(chars)
				r := bufio.NewReader(output)
				for {
					b, e := r.ReadByte()
					if e != nil {
						return
					}
					select {
					case chars <- b:
					case <-ctx.Done():
						return
					}
				}
			}()
			var transcript strings.Builder
			answered := false
			for b := range chars {
				transcript.WriteByte(b)
				if !answered && strings.Contains(transcript.String(), "Load next page?") {
					require.Eventually(t, func() bool {
						state, err := term.GetState(int(slave.Fd()))

						return err == nil && !reflect.DeepEqual(state, initialState)
					}, 5*time.Second, time.Millisecond, "terminal ready for input")
					answer := "\r"
					if mode == "decline" {
						answer = "n"
					}
					_, err = terminal.WriteString(answer)
					require.NoError(t, err)
					answered = true
				}
			}
			wait()
			require.NoError(t, waitErr, transcript.String())
			require.True(t, answered, transcript.String())
			require.Contains(t, transcript.String(), "PAGER_COMPLETE")
			require.Contains(t, transcript.String(), "Widgets (Page 1)")
			switch mode {
			case "next":
				require.Contains(t, transcript.String(), "RENDER_PAGE_2")
				require.Contains(t, transcript.String(), "Widgets (Page 2)")
				require.Contains(t, transcript.String(), "End of widgets.")
			case "empty":
				require.NotContains(t, transcript.String(), "RENDER_PAGE_2")
				require.NotContains(t, transcript.String(), "Widgets (Page 2)")
				require.Contains(t, transcript.String(), "No more widgets.")
				require.NotContains(t, transcript.String(), "No widgets found.")
				require.NotContains(t, transcript.String(), "Create a widget.")
			case "decline":
				require.NotContains(t, transcript.String(), "RENDER_PAGE_2")
				require.NotContains(t, transcript.String(), "Widgets (Page 2)")
			}
		})
	}
}
