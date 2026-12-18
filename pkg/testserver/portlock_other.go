//go:build !unix

package testserver

import (
	"fmt"
	"os"
)

// portLockRoot is where the port block files live.
func portLockRoot() string {
	return os.TempDir()
}

// lockPortBlock opens a port block's file without locking it. Without flock,
// blocks are exclusive only within one process: the allocator itself never
// takes a block twice. The test suites run on Unix.
func lockPortBlock(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening the port block lock %s: %w", path, err)
	}

	return file, nil
}
