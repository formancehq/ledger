package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestServerRejectsRestoreWithoutCompatibleSchema(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name       string
		marker     string
		copiedLive bool
		wantError  string
	}{
		{name: "marker lost before first boot", wantError: "restore checkpoint has no RESTORED marker"},
		{name: "marker lost after checkpoint copied", copiedLive: true, wantError: "restore checkpoint has no RESTORED marker"},
		{name: "legacy marker", marker: `{"lastAppliedIndex":12}`, wantError: "RESTORED marker has no storage schema version"},
		{name: "older schema", marker: `{"lastAppliedIndex":12,"storageSchemaVersion":3}`, wantError: "storage schema version 3 is too old"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			baseDir := t.TempDir()
			dataDir := filepath.Join(baseDir, "data")
			liveDir := filepath.Join(dataDir, "live")
			checkpoint := filepath.Join(dataDir, "checkpoints", "0")
			require.NoError(t, os.MkdirAll(checkpoint, 0o750))
			store, err := dal.OpenDirect(checkpoint, logging.Testing())
			require.NoError(t, err)
			require.NoError(t, store.Close())
			markerPath := filepath.Join(dataDir, "RESTORED")
			if tt.marker != "" {
				require.NoError(t, os.WriteFile(markerPath, []byte(tt.marker), 0o600))
			}
			if tt.copiedLive {
				require.NoError(t, dal.HardLink(checkpoint, liveDir))
			}
			before, err := os.ReadDir(checkpoint)
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			command := NewRunCommand()
			command.SetArgs([]string{
				"--bootstrap", "--node-id=1", "--cluster-id=restore-schema-test",
				"--data-dir=" + dataDir, "--wal-dir=" + filepath.Join(baseDir, "wal"),
				"--unsafe-skip-config-validation",
			})
			err = command.ExecuteContext(ctx)
			require.ErrorContains(t, err, tt.wantError)
			require.NoError(t, ctx.Err())

			after, err := os.ReadDir(checkpoint)
			require.NoError(t, err)
			require.Equal(t, before, after)
			if tt.marker == "" {
				require.NoFileExists(t, markerPath)
			} else {
				marker, err := os.ReadFile(markerPath)
				require.NoError(t, err)
				require.Equal(t, tt.marker, string(marker))
			}
			if !tt.copiedLive {
				require.NoDirExists(t, liveDir)

				return
			}

			live, err := dal.OpenReadOnly(liveDir, logging.Testing())
			require.NoError(t, err)
			defer func() { require.NoError(t, live.Close()) }()
			persisted, err := query.ReadPersistedConfig(live)
			require.NoError(t, err)
			require.Nil(t, persisted)
		})
	}
}
