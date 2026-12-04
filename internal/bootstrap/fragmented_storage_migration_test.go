package bootstrap

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/logintegrity"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
	"github.com/formancehq/ledger/v3/internal/storage/transactionrecord"
)

func migrationTestSigningLog(sequence uint64) *commonpb.Log {
	revoked := &commonpb.RevokedSigningKeyLog{KeyId: "root"}
	for i := range 2048 {
		revoked.CascadedKeyIds = append(revoked.CascadedKeyIds, fmt.Sprintf("key-%016x", i))
	}

	return &commonpb.Log{Sequence: sequence, Payload: &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RevokeSigningKey{RevokeSigningKey: revoked},
	}}
}

func migrationTestWrite(t *testing.T, store *dal.Store, stage func(*dal.WriteSession)) {
	t.Helper()
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	stage(batch)
	require.NoError(t, batch.Commit())
	require.NoError(t, store.SyncWAL())
}

func TestSigningLogMigrationResumesAfterAtomicRecordFailure(t *testing.T) {
	t.Parallel()

	path := t.TempDir()
	newStore := func() *dal.Store {
		t.Helper()
		store, err := dal.NewStore(path, logging.Testing(), noop.Meter{}, dal.DefaultConfig())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })

		return store
	}
	store := newStore()
	cfg := validBaseConfig()
	anchor := &commonpb.PersistedConfig{
		NodeId: cfg.RaftConfig.NodeID, ClusterId: cfg.ClusterID, StorageSchemaVersion: fragmentedStorageMigrationSource,
	}
	first, second := migrationTestSigningLog(2), migrationTestSigningLog(3)
	auditKey := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(3).Build()
	audit := &auditpb.AuditEntry{Sequence: 3, ProposalId: 914}
	migrationTestWrite(t, store, func(batch *dal.WriteSession) {
		require.NoError(t, SavePersistedConfig(batch, anchor))
		require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{}))
		require.NoError(t, batch.SetProto(signingMigrationLogKey(1), &commonpb.Log{Sequence: 1}))
		require.NoError(t, batch.SetProto(signingMigrationLogKey(2), first))
		require.NoError(t, batch.SetProto(signingMigrationLogKey(3), second))
		require.NoError(t, batch.SetProto(auditKey, audit))
	})
	readDigest := func(s *dal.Store, last uint64) logintegrity.RangeDigest {
		t.Helper()
		reader, err := s.NewReadHandle()
		require.NoError(t, err)
		defer func() { require.NoError(t, reader.Close()) }()
		digest, err := logintegrity.DigestRange(t.Context(), reader, 1, last)
		require.NoError(t, err)

		return digest
	}
	expectedDigest := readDigest(store, 3)
	originalAudit, err := dal.GetValue(store, auditKey)
	require.NoError(t, err)

	migration, err := openFragmentedStorageMigration(t.Context(), store)
	require.NoError(t, err)
	// Startup must still enforce identity before resuming the migration.
	wrong := cfg
	wrong.RaftConfig.NodeID++
	var mismatch *ConfigMismatchError
	require.ErrorAs(t, ValidateOrPersistConfig(t.Context(), store, wrong, logging.Testing(), false), &mismatch)
	require.Equal(t, "node-id", mismatch.Field)
	complete, err := migration.step(t.Context(), 4096)
	require.NoError(t, err)
	require.False(t, complete)
	require.Equal(t, uint64(2), migration.after)
	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	_, unpublishedErr := query.ReadLogBySequence(t.Context(), handle, 2)
	require.NoError(t, handle.Close())
	require.ErrorContains(t, unpublishedErr, "migration is still in progress")

	broken := second.CloneVT()
	ids := broken.GetPayload().GetRevokeSigningKey().GetCascadedKeyIds()
	ids[len(ids)-1] = strings.Repeat("x", logrecord.MaxSigningFieldBlock)
	migrationTestWrite(t, store, func(batch *dal.WriteSession) {
		require.NoError(t, batch.SetProto(signingMigrationLogKey(3), broken))
	})
	complete, err = migration.step(t.Context(), 4096)
	require.ErrorContains(t, err, "does not fit in a fragment")
	require.False(t, complete)
	require.NoError(t, store.Close())

	store = newStore()
	migration, err = openFragmentedStorageMigration(t.Context(), store)
	require.NoError(t, err)
	require.Equal(t, uint64(2), migration.after, "failed conversion did not advance durable progress")
	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	var groups []uint64
	require.NoError(t, logrecord.ScanSigningFragmentSequences(t.Context(), dal.OrderedPebble(reader), func(sequence uint64) error {
		groups = append(groups, sequence)

		return nil
	}))
	require.Equal(t, []uint64{2}, groups, "no fragments from the failed batch may survive")
	last, err := query.ReadLastLog(reader)
	require.NoError(t, err)
	require.True(t, broken.EqualVT(last), "the failed replacement retained the complete legacy row")
	require.NoError(t, reader.Close())

	migrationTestWrite(t, store, func(batch *dal.WriteSession) {
		require.NoError(t, batch.SetProto(signingMigrationLogKey(3), second))
	})
	complete, err = migration.step(t.Context(), 4096)
	require.NoError(t, err)
	require.False(t, complete)
	complete, err = migration.step(t.Context(), 4096)
	require.NoError(t, err)
	require.False(t, complete, "the policy phases still must run even after the last log")
	for _, phase := range []policyrecord.Projection{policyrecord.Canonical, policyrecord.Global, transactionFragmentPhase} {
		require.Equal(t, phase, migration.projection)
		complete, err = migration.step(t.Context(), 4096)
		require.NoError(t, err)
	}
	require.True(t, complete)
	require.Equal(t, expectedDigest, readDigest(store, 3))
	auditAfter, err := dal.GetValue(store, auditKey)
	require.NoError(t, err)
	require.Equal(t, originalAudit, auditAfter)

	_, err = store.CreateSnapshot()
	require.NoError(t, err)
	sentinel := migrationTestSigningLog(4)
	migrationTestWrite(t, store, func(batch *dal.WriteSession) {
		marker, err := logrecord.StageSigningCascade(4, sentinel, batch.SetBytes)
		require.NoError(t, err)
		require.NoError(t, batch.SetBytes(signingMigrationLogKey(4), marker))
	})
	secondCheckpoint, err := store.CreateSnapshot()
	require.NoError(t, err)
	secondDigest := readDigest(store, 4)
	migrationTestWrite(t, store, func(batch *dal.WriteSession) {
		require.NoError(t, batch.SetProto(signingMigrationLogKey(5), &commonpb.Log{Sequence: 5}))
	})
	require.NoError(t, store.RestoreCheckpoint(secondCheckpoint))
	require.Equal(t, secondDigest, readDigest(store, 4))

	reader, err = store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	last, err = query.ReadLastLog(reader)
	require.NoError(t, err)
	require.True(t, sentinel.EqualVT(last), "restore must include the post-first-checkpoint fragments")
	progress, err := dal.GetValue(reader, fragmentedStorageMigrationKey())
	require.NoError(t, err)
	require.Nil(t, progress)
}

func TestSigningLogMigrationRejectsPrematureManifestWithoutFragments(t *testing.T) {
	t.Parallel()

	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.Meter{}, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	anchor := &commonpb.PersistedConfig{NodeId: 1, ClusterId: "test", StorageSchemaVersion: fragmentedStorageMigrationSource}
	log := &commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RevokeSigningKey{RevokeSigningKey: &commonpb.RevokedSigningKeyLog{KeyId: "root"}},
	}}
	marker, err := logrecord.StageSigningCascade(1, log, func(_, _ []byte) error {
		t.Fatal("an empty cascade has no fragment rows")

		return nil
	})
	require.NoError(t, err)
	migrationTestWrite(t, store, func(batch *dal.WriteSession) {
		require.NoError(t, SavePersistedConfig(batch, anchor))
		require.NoError(t, batch.SetBytes(signingMigrationLogKey(1), marker))
	})

	migration, err := openFragmentedStorageMigration(t.Context(), store)
	require.NoError(t, err)
	complete, err := migration.step(t.Context(), 4096)
	require.ErrorContains(t, err, "ahead of migration progress")
	require.False(t, complete)
	require.Zero(t, migration.after)
	progress, err := dal.GetValue(store, fragmentedStorageMigrationKey())
	require.NoError(t, err)
	require.Equal(t, make([]byte, 9), progress, "failed conversion did not clear or advance the durable barrier")
}

func TestFragmentedStorageMigrationResumesBetweenPolicyRows(t *testing.T) {
	t.Parallel()

	path := t.TempDir()
	newStore := func() *dal.Store {
		t.Helper()
		store, err := dal.NewStore(path, logging.Testing(), noop.Meter{}, dal.DefaultConfig())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })

		return store
	}
	store := newStore()
	const ledger = "ledger"
	canonical := &commonpb.LedgerInfo{Name: ledger, AccountTypes: map[string]*commonpb.AccountType{
		"canonical": {Name: "canonical", Pattern: "canonical:{id}"},
	}}
	global := &commonpb.LedgerInfo{Name: ledger, MetadataSchema: &commonpb.MetadataSchema{
		LedgerFields: map[string]*commonpb.MetadataFieldSchema{"status": {Type: commonpb.MetadataType_METADATA_TYPE_BOOL}},
	}}
	canonicalKey, err := policyrecord.OwnerKey(policyrecord.Canonical, ledger)
	require.NoError(t, err)
	globalKey, err := policyrecord.OwnerKey(policyrecord.Global, ledger)
	require.NoError(t, err)
	oldTransactions := []*commonpb.TransactionState{
		{CreatedByLog: 10, Metadata: commonpb.MetadataFromGoMap(map[string]string{"first": "a", "second": "b"})},
		{CreatedByLog: 20, Metadata: commonpb.MetadataFromGoMap(map[string]string{"third": "c"})},
	}
	txKeys := [][]byte{
		(domain.TransactionKey{LedgerName: ledger, ID: 1}).Bytes(),
		(domain.TransactionKey{LedgerName: ledger, ID: 2}).Bytes(),
	}
	anchor := &commonpb.PersistedConfig{NodeId: 1, ClusterId: "test", StorageSchemaVersion: fragmentedStorageMigrationSource}
	migrationTestWrite(t, store, func(batch *dal.WriteSession) {
		require.NoError(t, SavePersistedConfig(batch, anchor))
		require.NoError(t, batch.SetProto(canonicalKey, canonical))
		require.NoError(t, batch.SetBytes(globalKey, []byte{0xff}))
		for i, old := range oldTransactions {
			require.NoError(t, batch.SetProto(transactionrecord.OwnerKey(txKeys[i]), old))
		}
	})
	migration, err := openFragmentedStorageMigration(t.Context(), store)
	require.NoError(t, err)
	for range 3 {
		done, err := migration.step(t.Context(), 8)
		require.NoError(t, err)
		require.False(t, done)
	}
	require.Equal(t, policyrecord.Global, migration.projection)
	done, err := migration.step(t.Context(), 8)
	require.ErrorContains(t, err, "decoding legacy ledger policy")
	require.False(t, done)
	require.NoError(t, store.Close())

	store = newStore()
	migration, err = openFragmentedStorageMigration(t.Context(), store)
	require.NoError(t, err)
	require.Equal(t, policyrecord.Global, migration.projection)
	require.Empty(t, migration.ownerKey)
	_, err = query.ReadCanonicalLedgerInfoFromStore(t.Context(), store, []byte(ledger))
	require.ErrorContains(t, err, "migration is still in progress")

	migrationTestWrite(t, store, func(batch *dal.WriteSession) {
		require.NoError(t, batch.SetProto(globalKey, global))
	})
	done, err = migration.step(t.Context(), 8)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, globalKey, migration.ownerKey)
	migration, err = openFragmentedStorageMigration(t.Context(), store)
	require.NoError(t, err)
	require.Equal(t, globalKey, migration.ownerKey)
	done, err = migration.step(t.Context(), 8)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, transactionFragmentPhase, migration.projection)
	done, err = migration.step(t.Context(), 1)
	require.NoError(t, err)
	require.False(t, done)
	require.Equal(t, transactionrecord.OwnerKey(txKeys[0]), migration.ownerKey)
	require.NoError(t, store.Close())

	store = newStore()
	migration, err = openFragmentedStorageMigration(t.Context(), store)
	require.NoError(t, err)
	require.Equal(t, transactionFragmentPhase, migration.projection)
	require.Equal(t, transactionrecord.OwnerKey(txKeys[0]), migration.ownerKey)
	done, err = migration.step(t.Context(), 8)
	require.NoError(t, err)
	require.True(t, done)
	for i, old := range oldTransactions {
		header, err := transactionrecord.ReadHeader(store, txKeys[i])
		require.NoError(t, err)
		require.True(t, header.Split)
		require.Empty(t, header.State.GetMetadata())
		got, err := query.ReadCanonicalTransactionFromStore(t.Context(), store, txKeys[i])
		require.NoError(t, err)
		require.True(t, old.EqualVT(got))
	}

	gotCanonical, err := query.ReadCanonicalLedgerInfoFromStore(t.Context(), store, []byte(ledger))
	require.NoError(t, err)
	require.Equal(t, canonical.MarshalDeterministicVT(nil), gotCanonical.MarshalDeterministicVT(nil))
	gotGlobal, err := query.GetLedgerByNameFromStore(t.Context(), store, ledger)
	require.NoError(t, err)
	require.Equal(t, global.MarshalDeterministicVT(nil), gotGlobal.MarshalDeterministicVT(nil))
}

func TestValidateOrPersistConfig_FragmentedStorageLifecycle(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"resume same node", "restore legacy checkpoint", "restore fragmented checkpoint"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			store := newTestStore(t)
			cfg := validBaseConfig()
			const ledger = "ledger-with-policy"
			info := &commonpb.LedgerInfo{Name: ledger, AccountTypes: map[string]*commonpb.AccountType{
				"user": {Name: "user", Pattern: "users:{id}"},
			}}
			log := migrationTestSigningLog(1)
			migrationTestWrite(t, store, func(batch *dal.WriteSession) {
				require.NoError(t, SavePersistedConfig(batch, &commonpb.PersistedConfig{
					NodeId: cfg.RaftConfig.NodeID, ClusterId: cfg.ClusterID, StorageSchemaVersion: fragmentedStorageMigrationSource,
				}))
				require.NoError(t, state.SaveClusterPolicy(batch, &commonpb.ClusterPolicy{}))
				for _, projection := range []policyrecord.Projection{policyrecord.Canonical, policyrecord.Global} {
					key, err := policyrecord.OwnerKey(projection, ledger)
					require.NoError(t, err)
					require.NoError(t, batch.SetProto(key, info))
				}
				require.NoError(t, batch.SetProto(signingMigrationLogKey(1), log))
			})

			switch mode {
			case "resume same node":
				migration, err := openFragmentedStorageMigration(t.Context(), store)
				require.NoError(t, err)
				done, err := migration.step(t.Context(), 4)
				require.NoError(t, err)
				require.False(t, done)
				require.Equal(t, uint64(1), migration.after)
				cancelled, cancel := context.WithCancel(t.Context())
				cancel()
				require.ErrorIs(t, ValidateOrPersistConfig(cancelled, store, cfg, logging.Testing(), false), context.Canceled)
				_, err = dal.ReadStorageLayout(store)
				require.ErrorContains(t, err, "migration is still in progress")
			case "restore legacy checkpoint", "restore fragmented checkpoint":
				if mode == "restore fragmented checkpoint" {
					require.NoError(t, ValidateOrPersistConfig(t.Context(), store, cfg, logging.Testing(), false))
				}
				require.NoError(t, attributes.PrepareForBackup(store))
				cfg.ClusterID += "-destination"
				cfg.RaftConfig.NodeID++
			}

			require.NoError(t, ValidateOrPersistConfig(t.Context(), store, cfg, logging.Testing(), false))
			require.NoError(t, ValidateOrPersistConfig(t.Context(), store, cfg, logging.Testing(), false))
			persisted, err := LoadPersistedConfig(store)
			require.NoError(t, err)
			require.Equal(t, CurrentStorageSchemaVersion, persisted.GetStorageSchemaVersion())
			require.Equal(t, cfg.ClusterID, persisted.GetClusterId())
			require.Equal(t, cfg.RaftConfig.NodeID, persisted.GetNodeId())
			layout, err := dal.ReadStorageLayout(store)
			require.NoError(t, err)
			require.Equal(t, dal.FragmentedStorageLayout, layout)
			got, err := query.GetLedgerByNameFromStore(t.Context(), store, ledger)
			require.NoError(t, err)
			require.True(t, info.EqualVT(got))
			canonical, err := query.ReadCanonicalLedgerInfoFromStore(t.Context(), store, []byte(ledger))
			require.NoError(t, err)
			require.True(t, info.EqualVT(canonical))
			reader, err := store.NewReadHandle()
			require.NoError(t, err)
			defer func() { require.NoError(t, reader.Close()) }()
			gotLog, err := query.ReadLastLog(reader)
			require.NoError(t, err)
			require.True(t, log.EqualVT(gotLog))
		})
	}
}
