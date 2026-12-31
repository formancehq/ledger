package cmd

import (
	"context"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/go-libs/v5/pkg/service"
	"github.com/formancehq/go-libs/v5/pkg/storage/bun/connect"
)

func TestPostgresMaxIdleConnsDefault(t *testing.T) {
	commands := map[string]func() *cobra.Command{
		"serve":   NewServeCommand,
		"worker":  NewWorkerCommand,
		"upgrade": NewBucketUpgrade,
	}

	for name, newCommand := range commands {
		t.Run(name, func(t *testing.T) {
			cmd := newCommand()
			flag := cmd.Flags().Lookup(connect.PostgresMaxIdleConnsFlag)
			require.NotNil(t, flag)
			require.Equal(t, "5", flag.DefValue)
			require.False(t, flag.Changed)

			maxIdleConns, err := cmd.Flags().GetInt(connect.PostgresMaxIdleConnsFlag)
			require.NoError(t, err)
			require.Equal(t, DefaultPostgresMaxIdleConns, maxIdleConns)
		})
	}
}

func TestPostgresMaxIdleConnsConnectionOptions(t *testing.T) {
	t.Run("default keeps idle connections", func(t *testing.T) {
		cmd := NewServeCommand()
		require.NoError(t, cmd.ParseFlags([]string{"--" + connect.PostgresURIFlag, "postgres://localhost/ledger"}))

		options, err := connect.ConnectionOptionsFromFlags(cmd.Flags(), context.Background())
		require.NoError(t, err)
		require.Equal(t, DefaultPostgresMaxIdleConns, options.MaxIdleConns)
	})

	t.Run("flag overrides the default, including zero", func(t *testing.T) {
		cmd := NewServeCommand()
		require.NoError(t, cmd.ParseFlags([]string{
			"--" + connect.PostgresURIFlag, "postgres://localhost/ledger",
			"--" + connect.PostgresMaxIdleConnsFlag, "0",
		}))

		options, err := connect.ConnectionOptionsFromFlags(cmd.Flags(), context.Background())
		require.NoError(t, err)
		require.Equal(t, 0, options.MaxIdleConns)
	})

	t.Run("environment overrides the default", func(t *testing.T) {
		t.Setenv("POSTGRES_MAX_IDLE_CONNS", "12")

		cmd := NewWorkerCommand()
		require.NoError(t, cmd.ParseFlags([]string{"--" + connect.PostgresURIFlag, "postgres://localhost/ledger"}))
		service.BindEnvToFlagSet(cmd.Flags())

		options, err := connect.ConnectionOptionsFromFlags(cmd.Flags(), context.Background())
		require.NoError(t, err)
		require.Equal(t, 12, options.MaxIdleConns)
	})
}
