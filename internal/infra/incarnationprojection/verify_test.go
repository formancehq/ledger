package incarnationprojection

import (
	"strconv"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestMetadataOnlyNumscriptLogTouchesAccountsWithWrites(t *testing.T) {
	t.Parallel()
	log := &commonpb.Log{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
		Apply: &commonpb.ApplyLedgerLog{
			LedgerName: "ledger",
			Log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{
				AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{AccountMetadata: map[string]*commonpb.MetadataMap{
					"users:alice": {Values: map[string]*commonpb.MetadataValue{"role": commonpb.NewStringValue("viewer")}},
					"users:bob":   {},
				}},
			}}},
		},
	}}}
	touched := make(map[domain.AccountKey]struct{})
	firstUsages := make(map[domain.AccountKey]*commonpb.Timestamp)
	metadata := make(map[domain.AccountKey]map[string]struct{})
	require.NoError(t, (&folder{}).processLog(log, &commonpb.Timestamp{Data: 7}, proposalAccountWrites{touched: touched, firstUsages: firstUsages, metadata: metadata}))
	require.Contains(t, metadata[domain.AccountKey{LedgerName: "ledger", Account: "users:alice"}], "role")
	require.Equal(t, map[domain.AccountKey]struct{}{
		{LedgerName: "ledger", Account: "users:alice"}: {},
	}, touched)
	require.Equal(t, map[domain.AccountKey]*commonpb.Timestamp{
		{LedgerName: "ledger", Account: "users:alice"}: {Data: 7},
	}, firstUsages)
}

// A malformed untouched scratch cell makes any account-wide scan fail. Its
// cardinality cannot affect metadata-only verification or a single-cell write.
func TestAccountTouchDoesNotReadUntouchedVolumeCells(t *testing.T) {
	t.Parallel()
	for _, cells := range []int{1, 1024} {
		t.Run(strconv.Itoa(cells), func(t *testing.T) {
			t.Parallel()
			volumes, err := newVolumeTracker(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, volumes.close()) })
			key := domain.AccountKey{LedgerName: "ledger", Account: "users:alice"}
			for color := range cells {
				volumeKey := domain.NewVolumeKey(key.LedgerName, key.Account, "USD", strconv.Itoa(color))
				require.NoError(t, volumes.db.Set(volumeKey.Bytes(), []byte{0xff}, pebble.NoSync))
			}
			f := &folder{volumes: volumes, seen: newAccountSeen(), attrs: attributes.New(), rows: map[domain.AccountKey]*commonpb.AccountIncarnation{
				key: {Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, BirthSequence: 1, VolumeCount: uint64(cells), LiveVolumeCount: uint64(cells)},
			}}
			require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: 2}, &commonpb.Timestamp{Data: 2}, 2, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, 0, 0, false))
			require.Equal(t, uint64(cells), f.rows[key].GetLiveVolumeCount())
			touched := make(map[domain.AccountKey]struct{})
			volumeTouched := make(map[domain.AccountKey]struct{})
			before := make(map[domain.VolumeKey]volumePresence)
			require.NoError(t, f.applyPostings("ledger", postingPayload("world", key.Account, "new-color", 1), touched, volumeTouched, before))
			deltas, liveDeltas, err := f.finalizeVolumes(before)
			require.NoError(t, err)
			require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: 3}, &commonpb.Timestamp{Data: 3}, 3, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, deltas[key], liveDeltas[key], true))
			require.Equal(t, uint64(cells+1), f.rows[key].GetVolumeCount())
			require.Equal(t, uint64(cells+1), f.rows[key].GetLiveVolumeCount())
		})
	}
}

func postingPayload(source, destination, color string, amount uint64) *commonpb.LedgerLogPayload {
	return &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
		CreatedTransaction: &commonpb.CreatedTransaction{Transaction: &commonpb.Transaction{Postings: []*commonpb.Posting{{
			Source: source, Destination: destination, Asset: "USD", Color: color,
			Amount: commonpb.NewUint256FromUint64(amount),
		}}}},
	}}
}

func TestTouchedCellLiveDeltasPreserveAccountLifecycle(t *testing.T) {
	t.Parallel()
	volumes, err := newVolumeTracker(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, volumes.close()) })
	key := domain.AccountKey{LedgerName: "ledger", Account: "users:alice"}
	f := &folder{volumes: volumes, seen: newAccountSeen(), attrs: attributes.New(), rows: make(map[domain.AccountKey]*commonpb.AccountIncarnation), compiled: make(map[string][]accounttype.CompiledType)}
	sequence := uint64(0)
	apply := func(persistence commonpb.AccountTypePersistence, postings ...*commonpb.LedgerLogPayload) {
		t.Helper()
		sequence++
		f.compiled["ledger"] = accounttype.CompileTypes(map[string]*commonpb.AccountType{
			"users": {Name: "users", Pattern: "users:{id}", Persistence: persistence},
		})
		touched := make(map[domain.AccountKey]struct{})
		volumeTouched := make(map[domain.AccountKey]struct{})
		before := make(map[domain.VolumeKey]volumePresence)
		for _, payload := range postings {
			require.NoError(t, f.applyPostings("ledger", payload, touched, volumeTouched, before))
		}
		deltas, liveDeltas, err := f.finalizeVolumes(before)
		require.NoError(t, err)
		require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: sequence}, &commonpb.Timestamp{Data: sequence}, sequence, persistence, deltas[key], liveDeltas[key], len(postings) > 0))
	}
	normal := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
	ephemeral := commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL
	apply(normal, postingPayload("world", key.Account, "red", 5), postingPayload("world", key.Account, "blue", 7))
	require.Equal(t, uint64(2), f.rows[key].GetLiveVolumeCount())
	apply(normal, postingPayload(key.Account, "world", "red", 5))
	require.Equal(t, uint64(2), f.rows[key].GetVolumeCount())
	require.Equal(t, uint64(1), f.rows[key].GetLiveVolumeCount())
	// The first-before state must survive repeated postings to the same cell.
	apply(ephemeral, postingPayload(key.Account, "world", "blue", 7), postingPayload("world", key.Account, "blue", 7))
	require.Equal(t, uint64(1), f.rows[key].GetLiveVolumeCount())
	apply(ephemeral, postingPayload(key.Account, "world", "blue", 7))
	require.NotContains(t, f.rows, key)
	require.Contains(t, f.closed, key)
	require.Nil(t, mustGetVolume(t, volumes, domain.NewVolumeKey("ledger", key.Account, "USD", "red")))
	apply(ephemeral, postingPayload("world", key.Account, "green", 9))
	require.Equal(t, sequence, f.rows[key].GetBirthSequence())
	require.Equal(t, uint64(1), f.rows[key].GetLiveVolumeCount())
	// Retain a NORMAL zero cell, then close through metadata-only conversion.
	apply(normal, postingPayload(key.Account, "world", "green", 9))
	require.Zero(t, f.rows[key].GetLiveVolumeCount())
	apply(ephemeral)
	require.NotContains(t, f.rows, key)
	require.Nil(t, mustGetVolume(t, volumes, domain.NewVolumeKey("ledger", key.Account, "USD", "green")))
}

func mustGetVolume(t *testing.T, volumes *volumeTracker, key domain.VolumeKey) *volumeTotals {
	t.Helper()
	value, err := volumes.get(key)
	require.NoError(t, err)

	return value
}

func TestVerifyEphemeralClosuresFollowOrderBoundaries(t *testing.T) {
	t.Parallel()
	for _, scenario := range []struct {
		name   string
		refund bool
		normal bool
	}{
		{name: "separate drains"}, {name: "fund drain refund", refund: true}, {name: "reopen as normal", refund: true, normal: true},
	} {
		name, refund := scenario.name, scenario.refund
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, err := dal.NewEphemeralStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close()) })
			at := &commonpb.Timestamp{Data: 7}
			logs := []*commonpb.Log{{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{CreateLedger: &commonpb.CreatedLedgerLog{Name: "ledger", AccountTypes: map[string]*commonpb.AccountType{
				"users": {Name: "users", Pattern: "users:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
			}}}}}}
			add := func(from, to string, purged ...string) {
				data := postingPayload(from, to, "", 5)
				data.GetCreatedTransaction().GetTransaction().Timestamp = at
				logs = append(logs, &commonpb.Log{Sequence: uint64(len(logs) + 1), Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "ledger", Log: &commonpb.LedgerLog{Data: data, Date: at, PurgedAccounts: purged}}}}})
			}
			add("world", "users:a")
			if refund {
				add("users:a", "world", "users:a")
				if scenario.normal {
					logs = append(logs, &commonpb.Log{Sequence: uint64(len(logs) + 1), Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "ledger", Log: &commonpb.LedgerLog{Date: at, Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AddedAccountType{AddedAccountType: &commonpb.AddedAccountTypeLog{AccountType: &commonpb.AccountType{Name: "users", Pattern: "users:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL}}}}}}}}})
				}
				add("world", "users:a")
			} else {
				add("world", "users:b")
				add("users:a", "world", "users:a")
				add("users:b", "world", "users:b")
			}
			batch := store.OpenWriteSession()
			require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{StorageSchemaVersion: dal.CurrentStorageSchemaVersion}))
			// One successful proposal contains the ledger and every transaction. Verify
			// consumes already chain-checked audit history, so hash checking is upstream.
			entry := &auditpb.AuditEntry{Sequence: 1, Timestamp: at, OrderCount: uint32(len(logs)), Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{MinLogSequence: 1, MaxLogSequence: uint64(len(logs))}}}
			batch.KeyBuilder.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(1)
			require.NoError(t, batch.SetProto(batch.KeyBuilder.Consume(), entry))
			for i, log := range logs {
				batch.KeyBuilder.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(log.GetSequence())
				require.NoError(t, batch.SetProto(batch.KeyBuilder.Consume(), log))
				batch.KeyBuilder.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(1).PutUint32(uint32(i))
				require.NoError(t, batch.SetProto(batch.KeyBuilder.Consume(), &auditpb.AuditItem{OrderIndex: uint32(i), LogSequence: log.GetSequence()}))
			}
			attrs := attributes.New()
			row := func(birth, live uint64, persistence commonpb.AccountTypePersistence) *commonpb.AccountIncarnation {
				return &commonpb.AccountIncarnation{BirthSequence: birth, Persistence: persistence, VolumeCount: 1, LiveVolumeCount: live, InsertedAt: at, UpdatedAt: at, FirstUsage: at}
			}
			worldLive := uint64(0)
			if refund {
				worldLive = 1
			}
			_, err = attrs.AccountIncarnation.Set(batch, (domain.AccountKey{LedgerName: "ledger", Account: "world"}).Bytes(), row(1, worldLive, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL))
			require.NoError(t, err)
			if refund {
				_, err = attrs.AccountIncarnation.Set(batch, (domain.AccountKey{LedgerName: "ledger", Account: "users:a"}).Bytes(), func() *commonpb.AccountIncarnation {
					if scenario.normal {
						return row(5, 1, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL)
					}

					return row(4, 1, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)
				}())
				require.NoError(t, err)
			}
			require.NoError(t, batch.Commit())
			handle, err := store.NewReadHandle()
			require.NoError(t, err)
			defer func() { require.NoError(t, handle.Close()) }()
			require.NoError(t, Verify(t.Context(), handle, logging.Testing()))
		})
	}
}
