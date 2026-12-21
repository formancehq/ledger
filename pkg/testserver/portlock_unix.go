//go:build unix

package testserver

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// portLockRoot is where the port block locks live. It is fixed rather than
// os.TempDir(): a test that re-executes itself with a replaced environment
// drops TMPDIR, and its locks must still be the ones its sibling processes see.
func portLockRoot() string {
	return "/tmp"
}

// lockPortBlock opens and locks a port block's file without waiting. It returns
// errPortBlockHeld when another process holds the lock.
//
// The returned file must stay open: closing it releases the lock. The kernel
// also releases it when the process exits, however it exits, so a crashed test
// binary never leaves a block taken.
func lockPortBlock(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening the port block lock %s: %w", path, err)
	}

	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close() // The lock was not taken; nothing else refers to the file.
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errPortBlockHeld
		}

		return nil, fmt.Errorf("locking the port block %s: %w", path, err)
	}

	return file, nil
}
