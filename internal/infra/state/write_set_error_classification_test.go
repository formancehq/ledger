package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// EN-1522 gap C — classify expected absence vs real error. Each site keeps
// domain.ErrNotFound as a documented soft outcome and propagates every other
// error loudly (invariant #7). The fault is injected as a genuine
// storage/cache fault (tag collision) via injectTagCollision.

// injectTagCollision forces the next KeyStore.Get for canonical to return a
// non-ErrNotFound *ErrCollisionDetected by storing an entry under the key's
// U128 id but with a deliberately mismatched tag. This is the state-package
// fault-injection seam for the invariant-#7 error-classification tests below:
// a genuine storage/cache fault, distinct from an absence.

func injectTagCollision[K attributes.Key, V any](t *testing.T, ks *attributes.KeyStore[K, V], canonical []byte, data V) {
	t.Helper()
	id, tag := attributes.NewKeyHasher().MakeKey(canonical)
	ks.M.Put(id, attributes.Entry[V]{Tag: tag ^ 0xBEEF, Data: data})
}

func TestGetSinkConfig_AbsentIsSoftNil(t *testing.T) {
	t.Parallel()

	buf, _, _ := newTestBuffer(t)

	cfg, err := buf.GetSinkConfig("nonexistent")
	require.NoError(t, err)
	require.Nil(t, cfg)
}

// TestGetSinkConfig_StorageFaultPropagates pins that a non-ErrNotFound fault
// surfaces instead of being reported as "no sink config".
func TestGetSinkConfig_StorageFaultPropagates(t *testing.T) {
	t.Parallel()

	buf, machine, _ := newTestBuffer(t)

	const name = "faulty-sink"
	injectTagCollision(t, machine.Registry.SinkConfigs.KeyStore(), domain.SinkConfigKey{Name: name}.Bytes(), &commonpb.SinkConfig{Name: name})

	cfg, err := buf.GetSinkConfig(name)
	require.Error(t, err)
	require.Nil(t, cfg)

	var collision *attributes.ErrCollisionDetected
	require.ErrorAs(t, err, &collision)
}

// --- C4: NumscriptVersionExists ---------------------------------------------

// TestNumscriptVersionExists_AbsentIsSoftFalse pins the documented soft
// outcome: an absent version returns (false, nil).
func TestNumscriptVersionExists_AbsentIsSoftFalse(t *testing.T) {
	t.Parallel()

	buf, _, _ := newTestBuffer(t)

	exists, err := buf.NumscriptVersionExists("ledger", "script", "1.0.0")
	require.NoError(t, err)
	require.False(t, exists)
}

// TestNumscriptVersionExists_StorageFaultPropagates pins that a non-ErrNotFound
// fault surfaces instead of being reported as "version does not exist" (which
// would let the caller write a duplicate).

func TestNumscriptVersionExists_StorageFaultPropagates(t *testing.T) {
	t.Parallel()

	buf, machine, _ := newTestBuffer(t)

	const (
		ledgerName = "ledger"
		scriptName = "script"
		version    = "1.0.0"
	)
	entryKey := domain.NumscriptEntryKey{LedgerName: ledgerName, Name: scriptName, Version: version}
	injectTagCollision(t, machine.Registry.NumscriptContents.KeyStore(), entryKey.Bytes(), &commonpb.NumscriptInfo{Name: scriptName, Version: version})

	exists, err := buf.NumscriptVersionExists(ledgerName, scriptName, version)
	require.Error(t, err)
	require.False(t, exists)

	var collision *attributes.ErrCollisionDetected
	require.ErrorAs(t, err, &collision)
}
