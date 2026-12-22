//go:build ignore

// Patch the pinned vtprotobuf generator's packed fixed32 boundary check for
// proposal capability declarations. Keep this in generation so regenerated
// sources cannot silently restore the unsafe decoder.
package main

import (
	"fmt"
	"os"
	"strings"
)

func main() {
	const auditPath = "pkg/proto/v3/ledgerpb/audit_vtproto.pb.go"
	const raftPath = "internal/proto/raftcmdpb/raft_cmd_vtproto.pb.go"
	paths := os.Args[1:]
	if len(paths) > 0 && paths[0] == "--" {
		paths = paths[1:]
	}
	if len(paths) == 0 {
		paths = []string{auditPath, raftPath}
	}
	for _, path := range paths {
		var arms int
		switch path {
		case auditPath:
			arms = 2
		case raftPath:
			arms = 1
		default:
			fmt.Fprintln(os.Stderr, "unexpected generated capability decoder:", path)
			os.Exit(1)
		}
		if err := fix(path, arms); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}

func fix(path string, arms int) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	source := string(raw)
	anchor := "elementCount = packedLen / 4\n\t\t\t\tif elementCount != 0 && len(m.RequiredCapabilities)"
	if strings.Count(source, anchor) != arms {
		return fmt.Errorf("%s: expected %d generated packed capability arms", path, arms)
	}
	for offset := 0; offset < len(source); {
		position := strings.Index(source[offset:], anchor)
		if position < 0 {
			break
		}
		position += offset
		var err error
		source, offset, err = fixArm(path, source, position)
		if err != nil {
			return err
		}
	}

	return os.WriteFile(path, []byte(source), 0o644)
}

func fixArm(path, source string, position int) (string, int, error) {
	start := strings.LastIndex(source[:position], "\t\t\t} else if wireType == 2 {")
	end := strings.Index(source[position:], "\t\t\t} else {")
	if start < 0 || end < 0 {
		return "", 0, fmt.Errorf("%s: cannot locate generated packed capability arm", path)
	}
	end += position
	arm := source[start:end]
	lengthCheck := "if packedLen < 0 {"
	readCheck := "if (iNdEx + 4) > l {"
	if strings.Count(arm, lengthCheck) != 1 || strings.Count(arm, readCheck) != 1 {
		return "", 0, fmt.Errorf("%s: unexpected generated packed capability decoder", path)
	}
	arm = strings.Replace(arm, lengthCheck, "if packedLen < 0 || packedLen%4 != 0 {", 1)
	arm = strings.Replace(arm, readCheck, "if (iNdEx + 4) > postIndex {", 1)
	return source[:start] + arm + source[end:], start + len(arm), nil
}
