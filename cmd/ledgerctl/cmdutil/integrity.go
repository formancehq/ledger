package cmdutil

import "fmt"

// IntegrityResult maps the number of integrity errors found by a check onto a
// command result. Any non-zero count is a hard failure so the CLI exits
// non-zero and operators can use `store check` to gate traffic.
//
// subject names what was checked and is used to build the error message, e.g.
// IntegrityResult("store check", 3) yields
// "store check failed: 3 integrity error(s)".
func IntegrityResult(subject string, errorCount int) error {
	if errorCount > 0 {
		return fmt.Errorf("%s failed: %d integrity error(s)", subject, errorCount)
	}

	return nil
}
