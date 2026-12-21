package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// gatedTypesFor builds the gatedLedgerTypes map partitionVolumes consumes,
// standing in for the resolution ValidateTransientVolumes performs through the
// gated Scope on the real apply path. Tests that drive partitionVolumes in
// isolation must seed it — an unseeded ledger is an invariant violation, by
// design (invariant #9).
func gatedTypesFor(infos ...*commonpb.LedgerInfo) map[string]gatedLedgerType {
	types := make(map[string]gatedLedgerType, len(infos))
	for _, info := range infos {
		types[info.GetName()] = gatedLedgerType{
			compiled: accounttype.CompileTypes(info.GetAccountTypes()),
			found:    true,
		}
	}

	return types
}

func TestIsVolumeZeroBalance(t *testing.T) {
	t.Parallel()

	t.Run("both nil", func(t *testing.T) {
		t.Parallel()
		require.True(t, isVolumeZeroBalance(&raftcmdpb.VolumePair{}))
	})

	t.Run("equal values", func(t *testing.T) {
		t.Parallel()
		v := &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(100),
			Output: commonpb.NewUint256FromUint64(100),
		}
		require.True(t, isVolumeZeroBalance(v))
	})

	t.Run("different values", func(t *testing.T) {
		t.Parallel()
		v := &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(100),
			Output: commonpb.NewUint256FromUint64(50),
		}
		require.False(t, isVolumeZeroBalance(v))
	})

	t.Run("input nil output set", func(t *testing.T) {
		t.Parallel()
		v := &raftcmdpb.VolumePair{
			Output: commonpb.NewUint256FromUint64(100),
		}
		require.False(t, isVolumeZeroBalance(v))
	})

	t.Run("input set output nil", func(t *testing.T) {
		t.Parallel()
		v := &raftcmdpb.VolumePair{
			Input: commonpb.NewUint256FromUint64(100),
		}
		require.False(t, isVolumeZeroBalance(v))
	})

	t.Run("both zero explicit", func(t *testing.T) {
		t.Parallel()
		v := &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(0),
			Output: commonpb.NewUint256FromUint64(0),
		}
		require.True(t, isVolumeZeroBalance(v))
	})

	t.Run("large equal values all limbs", func(t *testing.T) {
		t.Parallel()
		v := &raftcmdpb.VolumePair{
			Input:  &commonpb.Uint256{V0: 1, V1: 2, V2: 3, V3: 4},
			Output: &commonpb.Uint256{V0: 1, V1: 2, V2: 3, V3: 4},
		}
		require.True(t, isVolumeZeroBalance(v))
	})

	t.Run("differ on high limb", func(t *testing.T) {
		t.Parallel()
		v := &raftcmdpb.VolumePair{
			Input:  &commonpb.Uint256{V0: 1, V1: 2, V2: 3, V3: 4},
			Output: &commonpb.Uint256{V0: 1, V1: 2, V2: 3, V3: 5},
		}
		require.False(t, isVolumeZeroBalance(v))
	})
}

func TestPartitionEphemeralVolumes(t *testing.T) {
	t.Parallel()

	machine, _, _ := newTestMachine(t)

	// Register a ledger with an ephemeral account type.
	ledgerInfo := &commonpb.LedgerInfo{
		Name: "test",
		Id:   1,
		AccountTypes: map[string]*commonpb.AccountType{
			"clearing": {
				Name:        "clearing",
				Pattern:     "clearing:{id}",
				Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
			},
			"user": {
				Name:    "user",
				Pattern: "users:{id}",
			},
		},
	}

	// Put ledger into the parent KeyStore so partitionEphemeralVolumes can find it.
	_, _, err := machine.Registry.Ledgers.KeyStore().Put(
		(&domain.LedgerKey{Name: "test"}).Bytes(),
		ledgerInfo,
	)
	require.NoError(t, err)

	derived := NewDerivedRegistry(machine.Registry)
	derived.Ledgers.Put(domain.LedgerKey{Name: "test"}, ledgerInfo)

	buf := &WriteSet{
		fsm:              machine,
		Derived:          derived,
		gatedLedgerTypes: gatedTypesFor(ledgerInfo),
	}

	updates := []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
		{
			// Ephemeral + zero balance → should be purged
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "clearing:tx1"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "clearing:tx1"}, Asset: "USD"}).Bytes(),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(100),
				Output: commonpb.NewUint256FromUint64(100),
			},
		},
		{
			// Ephemeral + non-zero balance → should be kept
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "clearing:tx2"}, Asset: "EUR"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "clearing:tx2"}, Asset: "EUR"}).Bytes(),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(200),
				Output: commonpb.NewUint256FromUint64(50),
			},
		},
		{
			// A persisted normal zero row must be kept but not classified as
			// newly created again on a later commit (EN-2051).
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "users:alice"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "users:alice"}, Asset: "USD"}).Bytes(),
			Old: kv.Some(&raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(0),
				Output: commonpb.NewUint256FromUint64(0),
			}),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(0),
				Output: commonpb.NewUint256FromUint64(0),
			},
		},
		{
			// No matching type + zero balance → should be kept
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "unknown:addr"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "unknown:addr"}, Asset: "USD"}).Bytes(),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(50),
				Output: commonpb.NewUint256FromUint64(50),
			},
		},
	}

	result, err := buf.partitionVolumes(updates)
	require.NoError(t, err)

	require.Len(t, result.purged, 1)
	require.Equal(t, "clearing:tx1", result.purged[0].Key.Account)

	require.Len(t, result.kept, 3)
	newKeptAccounts := make([]string, 0, len(result.kept))
	for _, update := range result.kept {
		if isNewVolumeUpdate(update) {
			newKeptAccounts = append(newKeptAccounts, update.Key.Account)
		}
	}
	require.ElementsMatch(t, []string{"clearing:tx2", "unknown:addr"}, newKeptAccounts)
	require.Empty(t, result.transient)
}

func TestPartitionVolumesTransient(t *testing.T) {
	t.Parallel()

	machine, _, _ := newTestMachine(t)

	ledgerInfo := &commonpb.LedgerInfo{
		Name: "test",
		Id:   1,
		AccountTypes: map[string]*commonpb.AccountType{
			"staging": {
				Name:        "staging",
				Pattern:     "staging:{id}",
				Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT,
			},
			"user": {
				Name:    "user",
				Pattern: "users:{id}",
			},
		},
	}

	_, _, err := machine.Registry.Ledgers.KeyStore().Put(
		(&domain.LedgerKey{Name: "test"}).Bytes(),
		ledgerInfo,
	)
	require.NoError(t, err)

	derived := NewDerivedRegistry(machine.Registry)
	derived.Ledgers.Put(domain.LedgerKey{Name: "test"}, ledgerInfo)

	buf := &WriteSet{
		fsm:              machine,
		Derived:          derived,
		gatedLedgerTypes: gatedTypesFor(ledgerInfo),
	}

	updates := []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
		{
			// Transient + zero balance → transient partition
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:tx1"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:tx1"}, Asset: "USD"}).Bytes(),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(100),
				Output: commonpb.NewUint256FromUint64(100),
			},
		},
		{
			// Transient + non-zero balance → transient partition (validation catches this later)
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:tx2"}, Asset: "EUR"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:tx2"}, Asset: "EUR"}).Bytes(),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(200),
				Output: commonpb.NewUint256FromUint64(50),
			},
		},
		{
			// Normal account → kept
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "users:alice"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "users:alice"}, Asset: "USD"}).Bytes(),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(100),
				Output: commonpb.NewUint256FromUint64(0),
			},
		},
	}

	result, err := buf.partitionVolumes(updates)
	require.NoError(t, err)

	require.Len(t, result.transient, 2)
	require.Len(t, result.kept, 1)
	require.Equal(t, "users:alice", result.kept[0].Key.Account)
	require.Empty(t, result.purged)
}

// TestPartitionVolumesTransient_PreExistingBalance covers the ephemeral-mirror
// lifecycle for an account that gained a non-zero balance under a default-normal
// policy before its pattern was matched by a TRANSIENT type. As long as the
// running cumulative stays unbalanced, the update is kept (0xF1 reflects the
// running cumulative). Once a batch brings it back to zero balance, the update
// is purged (0xF1 deleted), and from then on the account behaves as steady-state
// transient.
func TestPartitionVolumesTransient_PreExistingBalance(t *testing.T) {
	t.Parallel()

	machine, _, _ := newTestMachine(t)

	ledgerInfo := &commonpb.LedgerInfo{
		Name: "test",
		Id:   1,
		AccountTypes: map[string]*commonpb.AccountType{
			"staging": {
				Name:        "staging",
				Pattern:     "staging:{id}",
				Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT,
			},
		},
	}

	_, _, err := machine.Registry.Ledgers.KeyStore().Put(
		(&domain.LedgerKey{Name: "test"}).Bytes(),
		ledgerInfo,
	)
	require.NoError(t, err)

	derived := NewDerivedRegistry(machine.Registry)
	derived.Ledgers.Put(domain.LedgerKey{Name: "test"}, ledgerInfo)

	buf := &WriteSet{
		fsm:              machine,
		Derived:          derived,
		gatedLedgerTypes: gatedTypesFor(ledgerInfo),
	}

	preExistingUnbalanced := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(100),
		Output: commonpb.NewUint256FromUint64(0),
	}

	updates := []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
		{
			// TRANSIENT + Old non-zero, New still non-zero → kept (draining phase).
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:draining"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:draining"}, Asset: "USD"}).Bytes(),
			Old:          kv.Some(preExistingUnbalanced),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(100),
				Output: commonpb.NewUint256FromUint64(50),
			},
		},
		{
			// TRANSIENT + Old non-zero, New zero-balance → purged (rebalance).
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:rebalanced"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:rebalanced"}, Asset: "USD"}).Bytes(),
			Old:          kv.Some(preExistingUnbalanced),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(100),
				Output: commonpb.NewUint256FromUint64(100),
			},
		},
		{
			// TRANSIENT + undefined Old (fresh or tombstoned after purge)
			// → steady-state transient.
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:steady"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:steady"}, Asset: "USD"}).Bytes(),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(42),
				Output: commonpb.NewUint256FromUint64(42),
			},
		},
		{
			// TRANSIENT + persisted all-zero Old means the account changed from
			// normal persistence; it must be purged rather than mistaken for an
			// absence placeholder (EN-2051).
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:zero-persisted"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:zero-persisted"}, Asset: "USD"}).Bytes(),
			Old: kv.Some(&raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(0),
				Output: commonpb.NewUint256FromUint64(0),
			}),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(1),
				Output: commonpb.NewUint256FromUint64(1),
			},
		},
		{
			// TRANSIENT + Old zero-balance but non-zero limbs: a row persisted
			// while the account was normal that already sits at input == output
			// (e.g. after a revert). The row exists in Pebble, so the update
			// must be purged — steady-state classification would strand it.
			Key:          domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:stranded"}, Asset: "USD"},
			CanonicalKey: (&domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:stranded"}, Asset: "USD"}).Bytes(),
			Old: kv.Some(&raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(100),
				Output: commonpb.NewUint256FromUint64(100),
			}),
			New: &raftcmdpb.VolumePair{
				Input:  commonpb.NewUint256FromUint64(150),
				Output: commonpb.NewUint256FromUint64(150),
			},
		},
	}

	result, err := buf.partitionVolumes(updates)
	require.NoError(t, err)

	require.Len(t, result.kept, 1)
	require.Equal(t, "staging:draining", result.kept[0].Key.Account)

	require.Len(t, result.purged, 3)
	require.Equal(t, "staging:rebalanced", result.purged[0].Key.Account)
	require.Equal(t, "staging:zero-persisted", result.purged[1].Key.Account)
	require.Equal(t, "staging:stranded", result.purged[2].Key.Account)

	require.Len(t, result.transient, 1)
	require.Equal(t, "staging:steady", result.transient[0].Key.Account)
}

// TestTombstoneVolumeCache_MarksKeyStoreAbsent guards the invariant that a
// purged/transient cell remains a cache hit but reads as absent. That both
// prevents cumulative values leaking into later batches and lets a later
// default-normal write be classified as newly persisted after a policy change.
func TestTombstoneVolumeCache_MarksKeyStoreAbsent(t *testing.T) {
	t.Parallel()

	buf, machine, dataStore := newTestBuffer(t)

	keyA := domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:tx1"}, Asset: "USD"}
	keyB := domain.VolumeKey{AccountKey: domain.AccountKey{LedgerName: "test", Account: "staging:tx2"}, Asset: "EUR"}

	// Simulate DerivedKeyStore.Merge having already written the cumulative value
	// into the parent KeyStore. Pre-fix, this state would survive the cache write
	// step and leak into the next batch.
	cumulativeA := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(100),
		Output: commonpb.NewUint256FromUint64(100),
	}
	cumulativeB := &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(50),
		Output: commonpb.NewUint256FromUint64(50),
	}

	_, _, err := machine.Registry.Volumes.KeyStore().Put(keyA.Bytes(), attributes.AccountValue[*raftcmdpb.VolumePair]{Payload: cumulativeA})
	require.NoError(t, err)
	_, _, err = machine.Registry.Volumes.KeyStore().Put(keyB.Bytes(), attributes.AccountValue[*raftcmdpb.VolumePair]{Payload: cumulativeB})
	require.NoError(t, err)

	// Sanity-check the precondition: the cumulative value is what GetKey returns.
	got, _, err := machine.Registry.Volumes.KeyStore().GetKey(keyA)
	require.NoError(t, err)
	require.Equal(t, uint64(100), got.Payload.GetInput().GetV0())
	require.Equal(t, uint64(100), got.Payload.GetOutput().GetV0())

	updates := []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
		{
			Key:          keyA,
			CanonicalKey: keyA.Bytes(),
			New:          cumulativeA,
		},
		{
			Key:          keyB,
			CanonicalKey: keyB.Bytes(),
			New:          cumulativeB,
		},
	}
	for i := range updates {
		updates[i].ID, updates[i].Tag = attributes.MakeKey(updates[i].CanonicalKey)
	}

	batch := dataStore.OpenWriteSession()
	require.NoError(t, buf.tombstoneVolumeCache(batch, 0, updates))
	require.NoError(t, batch.Commit())

	// After the call, both keys remain cache-resident tombstones and read as
	// absent; readVolumeOrZero is the layer that synthesizes {0, 0}.
	for _, key := range []domain.VolumeKey{keyA, keyB} {
		_, _, err := machine.Registry.Volumes.KeyStore().GetKey(key)
		require.ErrorIs(t, err, domain.ErrNotFound)

		entry, ok := machine.Registry.Volumes.KeyStore().GetEntry(key.Bytes())
		require.True(t, ok)
		require.True(t, entry.Deleted, "expected cache tombstone for %s", key.Account)
	}
}

// TestTombstoneVolumeCache_Empty is a no-op early-return guard so callers can hand
// it an empty slice without an allocated batch write.
func TestTombstoneVolumeCache_Empty(t *testing.T) {
	t.Parallel()

	buf, _, dataStore := newTestBuffer(t)
	batch := dataStore.OpenWriteSession()

	require.NoError(t, buf.tombstoneVolumeCache(batch, 0, nil))
	require.NoError(t, batch.Commit())
}

func TestIsVolumeZeroBalance_Transient(t *testing.T) {
	t.Parallel()

	t.Run("equal input/output → zero balance", func(t *testing.T) {
		t.Parallel()

		vol := &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(100),
			Output: commonpb.NewUint256FromUint64(100),
		}
		require.True(t, isVolumeZeroBalance(vol))
	})

	t.Run("unequal input/output → non-zero balance", func(t *testing.T) {
		t.Parallel()

		vol := &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(100),
			Output: commonpb.NewUint256FromUint64(50),
		}
		require.False(t, isVolumeZeroBalance(vol))
	})
}

// TestBuildPurgedByLog_KeepsAssetDimension guards against the over-attribution
// bug where a multi-asset account would mark every log touching it as purged
// regardless of which asset was actually purged. With (account, asset)
// keying, only orders that touched the purged asset cell appear in the
// resulting per-log slice.
func TestBuildPurgedByLog_KeepsAssetDimension(t *testing.T) {
	t.Parallel()

	const ledger = "ledger-a"
	account := "ephemeral:multi"

	// purged set contains only (account, USD) — the EUR cell is kept.
	purged := map[volumeSetKey]struct{}{
		{Ledger: ledger, Account: account, Asset: "USD"}: {},
	}

	// Order 0 touches (account, EUR) — must NOT appear in the output.
	// Order 1 touches (account, USD) — must appear in out[1].
	perOrderVolumeKeys := [][]domain.VolumeKey{
		{{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Asset: "EUR"}},
		{{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Asset: "USD"}},
	}

	out := buildTouchedByLog(perOrderVolumeKeys, purged)
	require.Len(t, out, 2)
	require.Empty(t, out[0], "order touching only kept assets must not appear in the touched set")
	require.Len(t, out[1], 1)
	require.Equal(t, account, out[1][0].GetAccount())
	require.Equal(t, "USD", out[1][0].GetAsset())
}
