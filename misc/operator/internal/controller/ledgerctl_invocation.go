package controller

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
}
