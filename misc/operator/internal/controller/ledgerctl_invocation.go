package controller

import "github.com/Masterminds/semver/v3"

// indexScopesVersion is the first Ledger release that checks index operations
// with ledger:ReadIndexes and ledger:WriteIndexes.
var indexScopesVersion = semver.MustParse("3.0.0-rc.6")

// ledgerctlInvocation keeps an operation's arguments and required authorization
// together. Callers declare scopes while building the operation; argument values
// are never parsed to select token privileges. Every scope must be granted by
// operatorCredentialScopes.
//
// Maintenance operations use scopes already granted by RC.5 operator keys.
// Pods load key allowlists only at startup, so claiming newer index scopes on
// those operations would block RC.5 to RC.6 stopped-upgrade preflight.
type ledgerctlInvocation struct {
	Args   []string
	Scopes []string
	// Stdin carries sensitive input separately from the command and exec URL.
	// Commands using it must not rely on stdout or stderr.
	Stdin []byte
	// PreIndexScopes replaces Scopes on servers older than indexScopesVersion,
	// which check index operations with the ledger and ops scopes. Set it on
	// every invocation that claims an index scope. The two sets are never
	// merged: an older server rejects a token that claims an index scope
	// missing from the allowlist it loaded at startup.
	PreIndexScopes []string
}

// forImageTag returns the invocation with the scopes that a server running tag
// checks. Only a published release older than indexScopesVersion selects
// PreIndexScopes; a development build or an unidentified image uses the current
// scope model.
func (i ledgerctlInvocation) forImageTag(tag string) ledgerctlInvocation {
	if len(i.PreIndexScopes) == 0 || developmentImageSuffix.MatchString(tag) {
		return i
	}
	if version := canonicalVersion(tag); version != nil && version.LessThan(indexScopesVersion) {
		i.Scopes = i.PreIndexScopes
	}

	return i
}
