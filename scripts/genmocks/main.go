// Command genmocks runs repository //go:generate directives concurrently and
// updates generated files only when their bytes change so unchanged outputs
// keep their modification timestamps.
package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
)

type directive struct {
	pkgDir      string
	sourceFile  string
	line        int
	args        []string
	isMockgen   bool
	rawDest     string
	destination string
}

func main() {
	repoRoot, err := locateRoot()
	if err != nil {
		fmt.Fprintf(os.Stderr, "genmocks: %v\n", err)
		os.Exit(1)
	}
	if err := run(repoRoot); err != nil {
		fmt.Fprintf(os.Stderr, "genmocks: %v\n", err)
		os.Exit(1)
	}
}

func locateRoot() (string, error) {
	if root := strings.TrimSpace(os.Getenv("LEDGER_REPO_ROOT")); root != "" {
		return filepath.Abs(root)
	}
	out, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return "", fmt.Errorf("locating repository root: %w", err)
	}

	return strings.TrimSpace(string(out)), nil
}

func run(repoRoot string) error {
	pkgDirs, err := listPackageDirs(repoRoot)
	if err != nil {
		return err
	}

	directives, err := scanDirectives(pkgDirs)
	if err != nil {
		return err
	}

	var mockgens, others []directive
	expectedGenerated := make(map[string]struct{}, len(directives))
	for _, d := range directives {
		if d.isMockgen && d.destination != "" {
			mockgens = append(mockgens, d)
			expectedGenerated[d.destination] = struct{}{}
		} else {
			others = append(others, d)
		}
	}

	// Remove orphan *_generated.go / *_generated_test.go files under internal/
	// that are no longer produced by any active //go:generate directive.
	if err := removeOrphans(filepath.Join(repoRoot, "internal"), expectedGenerated); err != nil {
		return err
	}

	gorootOut, err := exec.Command("go", "env", "GOROOT").Output()
	if err != nil {
		return fmt.Errorf("resolving GOROOT: %w", err)
	}
	goroot := strings.TrimSpace(string(gorootOut))

	if err := runMockgensParallel(mockgens, goroot); err != nil {
		return err
	}

	for _, d := range others {
		cmd := exec.Command(d.args[0], d.args[1:]...) // #nosec G204 -- Directives come from tracked repository //go:generate lines.
		cmd.Dir = d.pkgDir
		cmd.Env = append(os.Environ(), "GOROOT="+goroot)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s:%d: %w\n%s", d.sourceFile, d.line, err, out)
		}
	}

	return nil
}

func listPackageDirs(repoRoot string) ([]string, error) {
	cmd := exec.Command("go", "list", "-f", "{{.Dir}}", "./...")
	cmd.Dir = repoRoot
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
			return nil, fmt.Errorf("go list ./...: %w\n%s", err, exitErr.Stderr)
		}

		return nil, fmt.Errorf("go list ./...: %w", err)
	}
	var dirs []string
	scanner := bufio.NewScanner(bytes.NewReader(out))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" {
			dirs = append(dirs, line)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return dirs, nil
}

func scanDirectives(pkgDirs []string) ([]directive, error) {
	var all []directive
	for _, dir := range pkgDirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", dir, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
				continue
			}
			fullPath := filepath.Join(dir, entry.Name())
			found, err := parseFileDirectives(dir, fullPath)
			if err != nil {
				return nil, err
			}
			all = append(all, found...)
		}
	}

	return all, nil
}

func parseFileDirectives(pkgDir, filePath string) ([]directive, error) {
	file, err := os.Open(filePath) // #nosec G304 -- Path comes from local repository package directory listing.
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()

	var result []directive
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := scanner.Text()
		if !strings.HasPrefix(line, "//go:generate ") && !strings.HasPrefix(line, "//go:generate\t") {
			continue
		}
		rest := strings.TrimSpace(strings.TrimPrefix(line, "//go:generate"))
		if rest == "" {
			continue
		}
		args, err := splitArgs(rest)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", filePath, lineNo, err)
		}
		if len(args) == 0 || strings.HasPrefix(args[0], "-command") {
			continue
		}
		d := directive{
			pkgDir:     pkgDir,
			sourceFile: filePath,
			line:       lineNo,
			args:       args,
		}
		if args[0] == "mockgen" {
			d.isMockgen = true
			if dest := extractDestination(args[1:]); dest != "" {
				d.rawDest = dest
				if !filepath.IsAbs(dest) {
					dest = filepath.Join(pkgDir, dest)
				}
				d.destination = filepath.Clean(dest)
			}
		}
		result = append(result, d)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scanning %s: %w", filePath, err)
	}

	return result, nil
}

func splitArgs(s string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inQuote := byte(0)
	hasToken := false

	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote != 0 {
			if c == '\\' && inQuote == '"' && i+1 < len(s) {
				i++
				cur.WriteByte(s[i])

				continue
			}
			if c == inQuote {
				inQuote = 0

				continue
			}
			cur.WriteByte(c)

			continue
		}
		switch c {
		case '"', '\'':
			inQuote = c
			hasToken = true
		case ' ', '\t':
			if hasToken {
				args = append(args, cur.String())
				cur.Reset()
				hasToken = false
			}
		default:
			cur.WriteByte(c)
			hasToken = true
		}
	}
	if inQuote != 0 {
		return nil, errors.New("unterminated quote in //go:generate directive")
	}
	if hasToken {
		args = append(args, cur.String())
	}

	return args, nil
}

func extractDestination(args []string) string {
	for i := range args {
		arg := args[i]
		if after, ok := strings.CutPrefix(arg, "-destination="); ok {
			return after
		}
		if after, ok := strings.CutPrefix(arg, "--destination="); ok {
			return after
		}
		if (arg == "-destination" || arg == "--destination") && i+1 < len(args) {
			return args[i+1]
		}
	}

	return ""
}

func replaceDestination(args []string, newDest string) []string {
	out := make([]string, len(args))
	copy(out, args)
	for i := range out {
		arg := out[i]
		if strings.HasPrefix(arg, "-destination=") {
			out[i] = "-destination=" + newDest

			return out
		}
		if strings.HasPrefix(arg, "--destination=") {
			out[i] = "--destination=" + newDest

			return out
		}
		if (arg == "-destination" || arg == "--destination") && i+1 < len(out) {
			out[i+1] = newDest

			return out
		}
	}

	return out
}

func runMockgensParallel(directives []directive, goroot string) error {
	if len(directives) == 0 {
		return nil
	}

	type result struct {
		dest  string
		bytes []byte
		err   error
	}

	workers := max(min(runtime.NumCPU(), len(directives)), 1)

	jobs := make(chan int, len(directives))
	for i := range directives {
		jobs <- i
	}
	close(jobs)

	results := make([]result, len(directives))
	pid := os.Getpid()
	baseEnv := append(os.Environ(), "GOROOT="+goroot)
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				d := directives[idx]
				destDir := filepath.Dir(d.destination)
				if err := os.MkdirAll(destDir, 0o750); err != nil {
					results[idx] = result{err: fmt.Errorf("creating directory for %s: %w", d.destination, err)}

					continue
				}
				// Place the staging file inside the destination directory with a
				// leading dot and no .go suffix so Go ignores it while mockgen
				// resolves go.mod and the target package import path identically
				// to the final destination.
				tmpPath := filepath.Join(destDir, fmt.Sprintf(".genmocks-tmp-%d-%03d", pid, idx))
				args := replaceDestination(d.args[1:], tmpPath)
				cmd := exec.Command(d.args[0], args...) // #nosec G204 -- Arguments come from tracked repository //go:generate mockgen lines.
				cmd.Dir = d.pkgDir
				cmd.Env = baseEnv
				out, err := cmd.CombinedOutput()
				if err != nil {
					_ = os.Remove(tmpPath)
					results[idx] = result{
						err: fmt.Errorf("%s:%d: %w\n%s", d.sourceFile, d.line, err, out),
					}

					continue
				}
				data, readErr := os.ReadFile(tmpPath) // #nosec G304 -- Path is created by this process.
				_ = os.Remove(tmpPath)
				if readErr != nil {
					results[idx] = result{err: fmt.Errorf("reading generated output for %s: %w", d.destination, readErr)}

					continue
				}
				data = restoreHeaderDestination(data, tmpPath, d.rawDest)
				results[idx] = result{
					dest:  d.destination,
					bytes: data,
				}
			}
		}()
	}
	wg.Wait()

	var errs []error
	for _, r := range results {
		if r.err != nil {
			errs = append(errs, r.err)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	// Write changed outputs after all workers complete so reflect-mode mockgen
	// invocations never observe half-written files in the same package.
	for _, r := range results {
		if err := writeIfChanged(r.dest, r.bytes); err != nil {
			return err
		}
	}

	return nil
}

func restoreHeaderDestination(data []byte, tmpPath, rawDest string) []byte {
	// mockgen echoes its CLI flags on the "//\tmockgen ..." header line.
	// Restore the original -destination argument so the generated file is
	// byte-for-byte identical to `go generate ./...`.
	return bytes.Replace(data, []byte(tmpPath), []byte(rawDest), 1)
}

func writeIfChanged(dest string, newBytes []byte) error {
	if oldBytes, err := os.ReadFile(dest); err == nil && bytes.Equal(oldBytes, newBytes) { // #nosec G304 -- Destination comes from tracked //go:generate directive.
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o750); err != nil {
		return fmt.Errorf("creating directory for %s: %w", dest, err)
	}
	if err := os.WriteFile(dest, newBytes, 0o600); err != nil { // #nosec G703 -- Destination comes from tracked //go:generate directive.
		return fmt.Errorf("writing %s: %w", dest, err)
	}

	return nil
}

func removeOrphans(internalRoot string, expected map[string]struct{}) error {
	if _, err := os.Stat(internalRoot); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	var orphans []string
	err := filepath.WalkDir(internalRoot, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		name := entry.Name()
		if !strings.HasSuffix(name, "_generated.go") && !strings.HasSuffix(name, "_generated_test.go") {
			return nil
		}
		cleaned := filepath.Clean(path)
		if _, ok := expected[cleaned]; !ok {
			orphans = append(orphans, cleaned)
		}

		return nil
	})
	if err != nil {
		return err
	}
	sort.Strings(orphans)
	for _, path := range orphans {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("removing orphan generated file %s: %w", path, err)
		}
	}

	return nil
}
