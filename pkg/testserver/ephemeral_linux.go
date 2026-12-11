//go:build linux

package testserver

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

const ephemeralRangePath = "/proc/sys/net/ipv4/ip_local_port_range"

// ephemeralPortStart returns the lowest port the kernel picks on its own.
func ephemeralPortStart() (int, error) {
	raw, err := os.ReadFile(ephemeralRangePath)
	if err != nil {
		return 0, fmt.Errorf("reading the ephemeral port range: %w", err)
	}

	return parseEphemeralRange(string(raw))
}

// parseEphemeralRange returns the first port of an ip_local_port_range value.
func parseEphemeralRange(raw string) (int, error) {
	fields := strings.Fields(raw)
	if len(fields) != 2 {
		return 0, fmt.Errorf("%s holds %q, want two ports", ephemeralRangePath, raw)
	}

	first, err := strconv.Atoi(fields[0])
	if err != nil {
		return 0, fmt.Errorf("%s holds %q: %w", ephemeralRangePath, raw, err)
	}

	return first, nil
}
