package proto

import (
	"net/url"
	"slices"
	"strings"

	"github.com/formancehq/ledger/v3/internal/pkg/connectionurl"
)

// InputURLRule describes the syntax expected by a generated admission check.
// It contains no credentials; invalid input is never returned in an error.
type InputURLRule struct {
	Schemes         []string
	AllowEmptyHost  bool
	SplitCommas     bool
	TrimSpace       bool
	ParseWithNetURL bool
}

// ValidInputURL applies a declared URL rule without resolving hosts, reading
// environment variables, or loading connector-specific driver options.
func ValidInputURL(raw string, rule InputURLRule) bool {
	if rule.SplitCommas {
		for part := range strings.SplitSeq(raw, ",") {
			if !validInputURLPart(part, rule) {
				return false
			}
		}

		return true
	}

	return validInputURLPart(raw, rule)
}

func validInputURLPart(raw string, rule InputURLRule) bool {
	if rule.TrimSpace {
		raw = strings.TrimSpace(raw)
	}
	if rule.ParseWithNetURL {
		parsed, err := url.Parse(raw)

		return err == nil && parsed.Scheme != "" &&
			(rule.AllowEmptyHost || parsed.Hostname() != "") &&
			(len(rule.Schemes) == 0 || slices.Contains(rule.Schemes, parsed.Scheme))
	}
	if len(rule.Schemes) == 0 {
		_, ok := connectionurl.ParseShape(raw, rule.AllowEmptyHost)

		return ok
	}
	_, ok := connectionurl.Parse(raw, rule.AllowEmptyHost, rule.Schemes...)

	return ok
}
