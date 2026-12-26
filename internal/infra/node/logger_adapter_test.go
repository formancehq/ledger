package node

import (
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestLoggerAdapter_Fatal(t *testing.T) {
	t.Parallel()

	logger := logging.Testing()
	adapter := NewLoggerAdapter(logger)

	require.PanicsWithValue(t, "fatal error", func() {
		adapter.Fatal("fatal error")
	})
}

func TestLoggerAdapter_Fatalf(t *testing.T) {
	t.Parallel()

	logger := logging.Testing()
	adapter := NewLoggerAdapter(logger)

	require.PanicsWithValue(t, "fatal: boom", func() {
		adapter.Fatalf("fatal: %s", "boom")
	})
}

func TestLoggerAdapter_Panic(t *testing.T) {
	t.Parallel()

	logger := logging.Testing()
	adapter := NewLoggerAdapter(logger)

	require.PanicsWithValue(t, "panic now", func() {
		adapter.Panic("panic now")
	})
}

func TestLoggerAdapter_Panicf(t *testing.T) {
	t.Parallel()

	logger := logging.Testing()
	adapter := NewLoggerAdapter(logger)

	require.PanicsWithValue(t, "panic: 99", func() {
		adapter.Panicf("panic: %d", 99)
	})
}
