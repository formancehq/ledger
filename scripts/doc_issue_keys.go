package main

import (
	"bytes"
	_ "embed"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf8"
)

var (
	docIssueKey   = regexp.MustCompile(`\b(?:EN|SEC|STRIX|JIRA)-[0-9]+\b`)
	atxHeading    = regexp.MustCompile(`^ {0,3}#{1,6}(?:[ \t]|$)`)
	setextHeading = regexp.MustCompile(`^ {0,3}(?:=+|-+)[ \t\r]*$`)

	// Each row allows only the listed occurrences of historical keys in one file.
	//go:embed doc-issue-key-exceptions.txt
	docIssueKeyExceptions string
)

func checkDocIssueKeys(files []string) bool {
	exceptions := make(map[string]string)
	for line := range strings.SplitSeq(docIssueKeyExceptions, "\n") {
		if path, keys, ok := strings.Cut(line, "\t"); ok {
			exceptions[path] = keys
		}
	}

	failed := false
	for _, path := range files {
		if !isIssueKeyDoc(path) {
			continue
		}

		findings, err := readDocIssueKeys(path, exceptions[path])
		if err != nil {
			fmt.Fprintf(os.Stderr, "check-repo-invariants: checking issue keys in %s: %v\n", path, err)
			failed = true

			continue
		}
		for _, item := range findings {
			printFinding(item)
			failed = true
		}
	}

	return failed
}

func isIssueKeyDoc(path string) bool {
	// Changelogs can preserve issue links for release traceability.
	return strings.HasPrefix(path, "docs/") && !strings.EqualFold(filepath.Base(path), "CHANGELOG.md")
}

func readDocIssueKeys(path, exceptions string) ([]finding, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("stating file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, nil
	}

	source, err := os.ReadFile(path) // #nosec G304 -- Paths come from the local Git file inventory.
	if err != nil {
		return nil, fmt.Errorf("reading file: %w", err)
	}
	if !utf8.Valid(source) || bytes.IndexByte(source, 0) >= 0 {
		return nil, nil
	}

	return findDocIssueKeys(path, source, exceptions), nil
}

func findDocIssueKeys(path string, source []byte, exceptions string) []finding {
	budget := make(map[string]int)
	for key := range strings.FieldsSeq(exceptions) {
		budget[key]++
	}
	architecture := strings.EqualFold(filepath.Ext(path), ".md") &&
		(strings.HasPrefix(path, "docs/technical/architecture/") ||
			strings.HasPrefix(path, "docs/technical/adr/") ||
			path == "docs/technical/architecture-overview.md")

	var findings []finding
	for lineNumber := 1; len(source) > 0; lineNumber++ {
		line, rest, _ := bytes.Cut(source, []byte("\n"))
		source = rest
		matches := docIssueKey.FindAllIndex(line, -1)
		if len(matches) == 0 {
			continue
		}

		next, _, _ := bytes.Cut(rest, []byte("\n"))
		title := architecture && (atxHeading.Match(line) || setextHeading.Match(next))
		for _, match := range matches {
			key := string(line[match[0]:match[1]])
			if !title && budget[key] > 0 {
				budget[key]--

				continue
			}
			findings = append(findings, finding{
				path:    path,
				line:    lineNumber,
				column:  match[0] + 1,
				message: fmt.Sprintf("remove issue key %s from repository documentation; describe the change instead", key),
			})
		}
	}

	return findings
}
