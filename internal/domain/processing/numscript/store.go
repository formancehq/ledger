package numscript

import (
	"math/big"
)

// MaxForceBalance is returned for all accounts when force mode is enabled.
// This effectively allows any amount to be sent from any account, bypassing
// balance checks in Numscript execution.
var MaxForceBalance = new(big.Int).Exp(big.NewInt(2), big.NewInt(256), nil)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source=store.go -destination=valuesource_generated_test.go -typed -package=numscript ValueSource
//go:generate mockgen -write_source_comment=false -write_package_comment=false -source=store.go -destination=numscriptmock/valuesource_generated.go -typed -package=numscriptmock ValueSource

// ValueSource provides the VM's per-key balance and metadata reads:
//
//   - admission time: values read from a Pebble snapshot;
//   - FSM apply time: values read through the coverage-gated Scope, which never
//     touches Pebble (invariant #3) and only admits keys admission declared in
//     the preload set (invariant #9).
//
// Balance returns the (Input - Output) balance for (account, asset, color); the
// color selects the segregated volume bucket (empty color is its own bucket). A
// fresh account with no volume must return a zero balance, not an error.
// Metadata returns the verbatim stored value and whether it was present.
type ValueSource interface {
	Balance(account, asset, color string) (*big.Int, error)
	Metadata(account, key string) (value string, present bool, err error)
}
