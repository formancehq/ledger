package controller

import (
	"fmt"
	"slices"
	"strings"
)

// ledgerctlCommandScopes lists, for each ledgerctl command the operator runs,
// the granular scopes that the server checks for every RPC the command sends.
// The key is the command path: the leading positional arguments.
//
// The operator mints one token per command with only these scopes instead of
// the whole operatorCredentialScopes list. A server rejects a token outright
// when it claims any scope outside the signing key's allowlist, and Pods load
// that allowlist only at startup. A token that claims a scope added by a later
// release therefore fails every command against Pods of an older release, even
// a command that does not need that scope. Least-privilege tokens keep the
// cluster, drain and backup commands usable on those Pods during an upgrade.
//
// Every scope here must also be in operatorCredentialScopes. The cluster,
// store and events entries use only scopes that every v3 release checks for
// those RPCs. The index entries follow the v3.0.0-rc.6 scope model: earlier
// servers checked index operations with the ledger and ops scopes and do not
// know the index scopes.
var ledgerctlCommandScopes = map[string][]string{
	"cluster status":          {"ledger:ReadCluster"},
	"cluster drain-status":    {"ledger:ReadCluster"},
	"cluster disk-usage":      {"ledger:ReadCluster"},
	"cluster begin-drain":     {"ledger:WriteCluster"},
	"cluster end-drain":       {"ledger:WriteCluster"},
	"cluster transfer-leader": {"ledger:WriteCluster"},
	"cluster remove-node":     {"ledger:WriteCluster"},
	// SetMaintenanceMode is an Apply request checked with WriteOps.
	"cluster maintenance enable":  {"ledger:WriteOps"},
	"cluster maintenance disable": {"ledger:WriteOps"},
	"store backup":                {"ledger:WriteCluster"},
	"events list":                 {"ledger:ReadOps"},
	"events add-sink":             {"ledger:WriteOps"},
	"events remove-sink":          {"ledger:WriteOps"},
	"ledgers get":                 {"ledger:ReadLedger"},
	"ledgers create":              {"ledger:WriteLedger"},
	"ledgers promote":             {"ledger:WriteLedger"},
	"ledgers delete":              {"ledger:WriteLedger"},
	"ledgers get-schema":          {"ledger:ReadAccount"},
	"ledgers set-metadata-type":   {"ledger:WriteMetadata"},
	"indexes create":              {"ledger:WriteIndexes"},
	"indexes drop":                {"ledger:WriteIndexes"},
	"indexes list":                {"ledger:ReadIndexes"},
}

// ledgerctlFlagScopes adds scopes that a flag makes a command require.
var ledgerctlFlagScopes = map[string]map[string][]string{
	// Each --index adds a CreateIndex request to the CreateLedger Apply batch.
	"ledgers create": {"--index": {"ledger:WriteIndexes"}},
	// Attribution reads the creation audit entries.
	"indexes list": {"--creation-key-prefix": {"ledger:ReadAudit"}},
}

// ledgerctlScopes returns the scopes a token needs to run the ledgerctl
// command described by args. It fails for a command missing from
// ledgerctlCommandScopes, so a new operator command cannot silently run with
// no scope or with a wider one.
func ledgerctlScopes(args []string) ([]string, error) {
	var positional []string
	for _, arg := range args {
		if strings.HasPrefix(arg, "-") {
			break
		}
		positional = append(positional, arg)
	}
	// Positional arguments such as a node ID may follow the command path, so
	// match the longest declared prefix.
	var command string
	var scopes []string
	for n := len(positional); n > 0; n-- {
		candidate := strings.Join(positional[:n], " ")
		if declared, ok := ledgerctlCommandScopes[candidate]; ok {
			command, scopes = candidate, slices.Clone(declared)

			break
		}
	}
	if scopes == nil {
		return nil, fmt.Errorf("no token scopes are declared for ledgerctl command %q", strings.Join(positional, " "))
	}

	flagScopes := ledgerctlFlagScopes[command]
	for i := len(strings.Fields(command)); i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if !strings.HasPrefix(arg, "-") {
			continue
		}
		name, _, inline := strings.Cut(arg, "=")
		for _, scope := range flagScopes[name] {
			if !slices.Contains(scopes, scope) {
				scopes = append(scopes, scope)
			}
		}
		// A value flag written "--name value" consumes the next argument,
		// even when that value looks like a flag: a ledger named "--index"
		// passed to --mirror-ledger-name must not add the index scope.
		if !inline && !ledgerctlBoolFlags[name] {
			i++
		}
	}

	return scopes, nil
}

// ledgerctlBoolFlags lists the boolean ledgerctl flags the operator may pass
// without a value. Every other flag written without "=" takes the next
// argument as its value. A boolean flag missing here can only hide a
// following flag, which leaves the token without a scope the server then
// requires; it can never add a scope.
var ledgerctlBoolFlags = map[string]bool{
	"--json":     true,
	"--yaml":     true,
	"--yes":      true,
	"--force":    true,
	"--insecure": true,
	"--all":      true,
	"--reverse":  true,
	"--analyze":  true,
}
