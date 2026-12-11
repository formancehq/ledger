//go:build darwin

package testserver

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// ephemeralPortStart returns the lowest port the kernel picks on its own.
func ephemeralPortStart() (int, error) {
	first, err := unix.SysctlUint32("net.inet.ip.portrange.first")
	if err != nil {
		return 0, fmt.Errorf("reading the ephemeral port range: %w", err)
	}

	return int(first), nil
}
