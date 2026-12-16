package incarnationprojection

import (
	"strconv"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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
	metadata := make(map[domain.AccountKey]map[string]struct{})
	require.NoError(t, (&folder{}).processLog(log, proposalAccountWrites{touched: touched, metadata: metadata}))
	require.Contains(t, metadata[domain.AccountKey{LedgerName: "ledger", Account: "users:alice"}], "role")
	require.Equal(t, map[domain.AccountKey]struct{}{
		{LedgerName: "ledger", Account: "users:alice"}: {},
	}, touched)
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
			require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: 2}, 2, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, 0, 0, false))
			require.Equal(t, uint64(cells), f.rows[key].GetLiveVolumeCount())
			touched := make(map[domain.AccountKey]struct{})
			volumeTouched := make(map[domain.AccountKey]struct{})
			before := make(map[domain.VolumeKey]volumePresence)
			require.NoError(t, f.applyPostings("ledger", postingPayload("world", key.Account, "new-color", 1), touched, volumeTouched, before))
			deltas, liveDeltas, err := f.finalizeVolumes(before)
			require.NoError(t, err)
			require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: 3}, 3, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, deltas[key], liveDeltas[key], true))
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
		require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: sequence}, sequence, persistence, deltas[key], liveDeltas[key], len(postings) > 0))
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

func TestTransientLogicalCellsRetainProposalBoundary(t *testing.T) {
	t.Parallel()
	for _, persisted := range []bool{false, true} {
		t.Run(strconv.FormatBool(persisted), func(t *testing.T) {
			t.Parallel()
			volumes, err := newVolumeTracker(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, volumes.close()) })
			key := domain.AccountKey{LedgerName: "ledger", Account: "users:alice"}
			cell := domain.NewVolumeKey(key.LedgerName, key.Account, "USD", "red")
			f := &folder{volumes: volumes, seen: newAccountSeen(), attrs: attributes.New(), rows: make(map[domain.AccountKey]*commonpb.AccountIncarnation), compiled: make(map[string][]accounttype.CompiledType)}
			f.compiled["ledger"] = accounttype.CompileTypes(map[string]*commonpb.AccountType{
				"users": {Name: "users", Pattern: "users:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
			})
			step := func(from, to string, amount uint64) {
				t.Helper()
				before := make(map[domain.VolumeKey]volumePresence)
				require.NoError(t, f.applyPostings("ledger", postingPayload(from, to, "red", amount), make(map[domain.AccountKey]struct{}), make(map[domain.AccountKey]struct{}), before))
				deltas, live, err := f.finalizeVolumes(before)
				require.NoError(t, err)
				require.NoError(t, f.touchWithVolumeDeltaMode(key, &commonpb.Timestamp{Data: 2}, 2, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, deltas[key], live[key], false, false))
			}
			if persisted {
				// Simulate the prior committed NORMAL lifetime, then its type conversion.
				before := make(map[domain.VolumeKey]volumePresence)
				require.NoError(t, f.applyPostings("ledger", postingPayload("world", key.Account, "red", 5), make(map[domain.AccountKey]struct{}), make(map[domain.AccountKey]struct{}), before))
				f.rows[key] = &commonpb.AccountIncarnation{BirthSequence: 1, VolumeCount: 1, LiveVolumeCount: 1}
				step(key.Account, "world", 5)
				require.Equal(t, uint64(1), f.rows[key].GetVolumeCount())
				require.Zero(t, f.rows[key].GetLiveVolumeCount())
				step("world", key.Account, 3)
			} else {
				step("world", key.Account, 5)
				require.NotNil(t, mustGetVolume(t, volumes, cell), "logical balance remains available to the next operation")
				step(key.Account, "world", 5)
			}
			require.NoError(t, f.finalizeTransientVolumes(&commonpb.Timestamp{Data: 2}))
			if persisted {
				require.Equal(t, uint64(1), f.rows[key].GetVolumeCount())
				require.Equal(t, uint64(1), f.rows[key].GetLiveVolumeCount())
				value := mustGetVolume(t, volumes, cell)
				require.Equal(t, "8", value.input.String())
				require.Equal(t, "5", value.output.String())
				step(key.Account, "world", 3)
				require.Equal(t, uint64(1), f.rows[key].GetVolumeCount(), "terminal zero is retained until proposal finalization")
				require.NoError(t, f.finalizeTransientVolumes(&commonpb.Timestamp{Data: 2}))
				require.Zero(t, f.rows[key].GetVolumeCount())
				require.Zero(t, f.rows[key].GetLiveVolumeCount())
				require.Nil(t, mustGetVolume(t, volumes, cell))
			} else {
				require.Nil(t, mustGetVolume(t, volumes, cell))
				require.NotContains(t, f.rows, key)
			}
		})
	}
}
