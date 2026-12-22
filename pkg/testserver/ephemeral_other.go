//go:build !linux && !darwin

package testserver

import (
	"fmt"
	"runtime"
)

func ephemeralPortStart() (int, error) {
	return 0, fmt.Errorf("the ephemeral port range of %s is unknown", runtime.GOOS)
}
