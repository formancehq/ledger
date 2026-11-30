package semver

import (
	"fmt"
	"strconv"
	"strings"
)

// Version represents a parsed semantic version with major, minor, and patch components.
type Version struct {
	Major uint32
	Minor uint32
	Patch uint32
}

// String returns the semver as "major.minor.patch".
func (v Version) String() string {
	return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
}

// Compare returns -1 if v < o, +1 if v > o, and 0 if they are equal.
func (v Version) Compare(o Version) int {
	switch {
	case v.Major != o.Major:
		if v.Major < o.Major {
			return -1
		}

		return 1
	case v.Minor != o.Minor:
		if v.Minor < o.Minor {
			return -1
		}

		return 1
	case v.Patch != o.Patch:
		if v.Patch < o.Patch {
			return -1
		}

		return 1
	default:
		return 0
	}
}

// Parse parses a strict, canonical "major.minor.patch" version string.
// Non-canonical forms (leading zeros, e.g. "01.0.0") are rejected: callers use
// the raw string as a storage key while comparing the parsed value, so two
// strings that parse equal but differ textually would diverge the projection.
func Parse(s string) (Version, error) {
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return Version{}, fmt.Errorf("invalid semver %q: expected major.minor.patch", s)
	}

	var v Version

	for i, part := range parts {
		if part == "" {
			return Version{}, fmt.Errorf("invalid semver %q: empty component", s)
		}

		n, err := strconv.ParseUint(part, 10, 32)
		if err != nil {
			return Version{}, fmt.Errorf("invalid semver %q: %w", s, err)
		}

		switch i {
		case 0:
			v.Major = uint32(n)
		case 1:
			v.Minor = uint32(n)
		case 2:
			v.Patch = uint32(n)
		}
	}

	if v.String() != s {
		return Version{}, fmt.Errorf("invalid semver %q: non-canonical form, expected %q", s, v.String())
	}

	return v, nil
}

// ParsePartial parses a canonical version string with 1, 2, or 3 parts.
// Returns the parsed components and depth (1, 2, or 3). Like Parse, it rejects
// non-canonical components (leading zeros, e.g. "01" or "1.02"), so a parsed
// selector always names the same stored keys as its raw string.
func ParsePartial(s string) (major, minor, patch uint32, depth int, err error) {
	parts := strings.Split(s, ".")
	if len(parts) < 1 || len(parts) > 3 {
		return 0, 0, 0, 0, fmt.Errorf("invalid partial semver %q: expected 1-3 parts", s)
	}

	depth = len(parts)
	for i, part := range parts {
		if part == "" {
			return 0, 0, 0, 0, fmt.Errorf("invalid partial semver %q: empty component", s)
		}

		n, parseErr := strconv.ParseUint(part, 10, 32)
		if parseErr != nil {
			return 0, 0, 0, 0, fmt.Errorf("invalid partial semver %q: %w", s, parseErr)
		}

		if strconv.FormatUint(n, 10) != part {
			return 0, 0, 0, 0, fmt.Errorf("invalid partial semver %q: non-canonical component %q", s, part)
		}

		switch i {
		case 0:
			major = uint32(n)
		case 1:
			minor = uint32(n)
		case 2:
			patch = uint32(n)
		}
	}

	return major, minor, patch, depth, nil
}
