package main

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

func TestPebbleCommandsRegistered(t *testing.T) {
	t.Parallel()

	root := newRootCommand()
	for _, name := range []string{"db", "find", "lsm", "manifest", "remotecat", "sstable", "wal", "blob"} {
		cmd, remaining, err := root.Find([]string{name})
		require.NoError(t, err)
		require.Empty(t, remaining)
		require.Equal(t, "ledger-pebble "+name, cmd.CommandPath())
	}
}

func TestPebbleInspectsLedgerSecondaryDatabases(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	readDir := filepath.Join(dataDir, "read-indexes")
	read, err := readstore.New(readDir, logging.NopZap(), readstore.DefaultConfig())
	require.NoError(t, err)
	require.NoError(t, read.Close())

	usageDir := filepath.Join(dataDir, "usage")
	usage, err := usagestore.New(usageDir, logging.NopZap(), usagestore.DefaultConfig())
	require.NoError(t, err)
	require.NoError(t, usage.Close())

	for _, path := range []string{
		filepath.Join(readDir, "readindex"),
		filepath.Join(usageDir, "usagedb"),
	} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			t.Parallel()
			root := newRootCommand()
			root.SetArgs([]string{"db", "check", path})
			require.NoError(t, root.Execute())
		})
	}
}
