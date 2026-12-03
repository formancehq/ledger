package proto

import "github.com/formancehq/ledger/v3/internal/pkg/semver"

// ValidInputSemverOrLatest accepts executable Numscript selectors at admission.
func ValidInputSemverOrLatest(value string) bool {
	if value == "latest" {
		return true
	}
	_, err := semver.Parse(value)

	return err == nil
}
