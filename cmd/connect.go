package cmd

import (
	"strconv"

	"github.com/spf13/pflag"

	"github.com/formancehq/go-libs/v5/pkg/storage/bun/connect"
)

// DefaultPostgresMaxIdleConns is the number of idle Postgres connections kept
// in the pool when --postgres-max-idle-conns is not set.
//
// go-libs registers the flag with a default of 0, and the pool then keeps no
// idle connection at all: every query opens a new connection and closes it
// right after. With TLS and AWS IAM authentication this adds a handshake and
// a token signature to each request (around 100 ms per write, see #2558).
// Idle connections are still closed after --postgres-conn-max-idle-time.
const DefaultPostgresMaxIdleConns = 5

// addConnectFlags registers the Postgres connection flags from go-libs and
// sets the ledger's own default for --postgres-max-idle-conns. An explicit
// value, including 0, from the command line or the environment still wins.
func addConnectFlags(flags *pflag.FlagSet) {
	connect.AddFlags(flags)

	flag := flags.Lookup(connect.PostgresMaxIdleConnsFlag)
	if flag == nil {
		return
	}
	defaultValue := strconv.Itoa(DefaultPostgresMaxIdleConns)
	if err := flag.Value.Set(defaultValue); err != nil {
		panic(err)
	}
	flag.DefValue = defaultValue
}
