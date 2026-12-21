package incarnationprojection

import (
	"strconv"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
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
			require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: 2}, &commonpb.Timestamp{Data: 2}, 2, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, 0, 0, false, false))
			require.Equal(t, uint64(cells), f.rows[key].GetLiveVolumeCount())
			touched := make(map[domain.AccountKey]struct{})
			volumeTouched := make(map[domain.AccountKey]struct{})
			before := make(map[domain.VolumeKey]volumePresence)
			require.NoError(t, f.applyPostings("ledger", postingPayload("world", key.Account, "new-color", 1), touched, volumeTouched, before))
			deltas, liveDeltas, err := f.finalizeVolumes(before)
			require.NoError(t, err)
			require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: 3}, &commonpb.Timestamp{Data: 3}, 3, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, deltas[key], liveDeltas[key], true, false))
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
		require.NoError(t, f.touchWithVolumeDelta(key, &commonpb.Timestamp{Data: sequence}, &commonpb.Timestamp{Data: sequence}, sequence, persistence, deltas[key], liveDeltas[key], len(postings) > 0, false))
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

func TestProposalFoldKeepsOrdinaryBirthAndFinalTransientChart(t *testing.T) {
	t.Parallel()
	f := newProjectionFoldFixture(t, map[string]*commonpb.AccountType{"ordinary": {Name: "ordinary", Pattern: "n:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}})
	logs := []*commonpb.Log{
		projectionFoldLog(10, nil),
		projectionFoldLog(11, postingPayload("world", "n:one", "", 5)),
		projectionFoldLog(12, postingPayload("n:one", "world", "", 5)),
		projectionFoldLog(13, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RemovedAccountType{RemovedAccountType: &commonpb.RemovedAccountTypeLog{Name: "ordinary"}}}),
	}
	require.NoError(t, f.processLogs(projectionFoldEntry(10), logs, nil))
	row := f.rows[domain.AccountKey{LedgerName: "ledger", Account: "n:one"}]
	require.NotNil(t, row)
	require.Equal(t, uint64(10), row.GetBirthSequence(), "ordinary birth uses the proposal minimum, not its first touching log")
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, row.GetPersistence())
	require.Equal(t, uint64(1), row.GetVolumeCount(), "the final NORMAL chart retains the balanced ordinary cell")
	require.Zero(t, row.GetLiveVolumeCount())
}

func TestProposalFoldSelectsFutureFallbackAndAttemptedEphemeralPatterns(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"future_addition", "hidden_fallback", "skipped_addition"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			types := map[string]*commonpb.AccountType{"normal": {Name: "normal", Pattern: "n:{id}"}}
			ephemeral := &commonpb.AccountType{Name: "ephemeral", Pattern: "n:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}
			if scenario == "hidden_fallback" {
				ephemeral.Pattern = "{pool}:{id}"
				types[ephemeral.GetName()] = ephemeral
			}
			if scenario == "future_addition" {
				delete(types, "normal") // Start from the default NORMAL policy.
			}
			f := newProjectionFoldFixture(t, types)
			logs := []*commonpb.Log{projectionFoldLog(10, nil), projectionFoldLog(11, postingPayload("n:one", "n:one", "", 0))}
			var attempted []*raftcmdpb.Order
			switch scenario {
			case "future_addition":
				logs = append(logs, projectionFoldLog(12, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AddedAccountType{AddedAccountType: &commonpb.AddedAccountTypeLog{AccountType: ephemeral}}}))
			case "hidden_fallback":
				logs = append(logs, projectionFoldLog(12, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RemovedAccountType{RemovedAccountType: &commonpb.RemovedAccountTypeLog{Name: "normal"}}}))
			case "skipped_addition":
				ephemeral.Name = "normal"
				attempted = []*raftcmdpb.Order{{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddAccountType{AddAccountType: &raftcmdpb.AddAccountTypeOrder{AccountType: ephemeral}}}}}}}}
			}
			require.NoError(t, f.processLogs(projectionFoldEntry(10), logs, attempted))
			key := domain.AccountKey{LedgerName: "ledger", Account: "n:one"}
			require.Equal(t, uint64(11), f.rows[key].GetBirthSequence(), "an EPHEMERAL candidate must be tracked from its first touch")
			if scenario == "skipped_addition" {
				return
			}
			metadata := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{AccountMetadata: map[string]*commonpb.MetadataMap{"n:one": {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("new")}}}}}}
			closing := projectionFoldLog(13, metadata)
			closing.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"n:one"}
			require.NoError(t, f.processLogs(projectionFoldEntry(13), []*commonpb.Log{closing}, nil))
			require.NotContains(t, f.rows, key, "metadata-only conversion closes the earlier NORMAL zero-balance lifetime")
			require.Nil(t, mustGetVolume(t, f.volumes, domain.NewVolumeKey("ledger", "n:one", "USD", "")))
		})
	}
}

func newProjectionFoldFixture(t *testing.T, types map[string]*commonpb.AccountType) *folder {
	t.Helper()
	volumes, err := newVolumeTracker(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, volumes.close()) })

	return &folder{volumes: volumes, seen: newAccountSeen(), attrs: attributes.New(), rows: make(map[domain.AccountKey]*commonpb.AccountIncarnation), types: map[string]map[string]*commonpb.AccountType{"ledger": types}, compiled: map[string][]accounttype.CompiledType{"ledger": accounttype.CompileTypes(types)}, deletes: make(map[string]struct{})}
}

func projectionFoldLog(sequence uint64, data *commonpb.LedgerLogPayload) *commonpb.Log {
	if created := data.GetCreatedTransaction(); created != nil {
		created.GetTransaction().Timestamp = &commonpb.Timestamp{Data: sequence}
	}

	return &commonpb.Log{Sequence: sequence, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "ledger", Log: &commonpb.LedgerLog{Data: data}}}}}
}

func projectionFoldEntry(minimum uint64) *auditpb.AuditEntry {
	return &auditpb.AuditEntry{Timestamp: &commonpb.Timestamp{Data: 100}, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{MinLogSequence: minimum}}}
}

func TestCandidateTransientOverlayBecomesNewEphemeralCell(t *testing.T) {
	t.Parallel()
	for _, drained := range []uint64{2, 5} {
		t.Run(strconv.FormatUint(drained, 10), func(t *testing.T) {
			t.Parallel()
			f := newProjectionFoldFixture(t, map[string]*commonpb.AccountType{"e": {Name: "e", Pattern: "e:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}})
			closing := projectionFoldLog(13, postingPayload("e:one", "world", "", drained))
			if drained == 5 {
				closing.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"e:one"}
			}
			logs := []*commonpb.Log{
				projectionFoldLog(10, postingPayload("world", "e:one", "", 5)),
				projectionFoldLog(11, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RemovedAccountType{RemovedAccountType: &commonpb.RemovedAccountTypeLog{Name: "e"}}}),
				projectionFoldLog(12, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AddedAccountType{AddedAccountType: &commonpb.AddedAccountTypeLog{AccountType: &commonpb.AccountType{Name: "e", Pattern: "e:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}}}),
				closing,
			}
			require.NoError(t, f.processLogs(projectionFoldEntry(10), logs, nil))
			key := domain.AccountKey{LedgerName: "ledger", Account: "e:one"}
			if drained == 5 {
				require.NotContains(t, f.rows, key)

				return
			}
			require.Equal(t, uint64(13), f.rows[key].GetBirthSequence())
			require.Equal(t, uint64(1), f.rows[key].GetVolumeCount())
			require.Equal(t, uint64(1), f.rows[key].GetLiveVolumeCount())
			volume := mustGetVolume(t, f.volumes, domain.NewVolumeKey("ledger", "e:one", "USD", ""))
			require.Equal(t, "5", volume.input.String())
			require.Equal(t, "2", volume.output.String())
		})
	}
}

func TestRemovedEphemeralBeforeFirstTouchKeepsProposalBirth(t *testing.T) {
	t.Parallel()
	f := newProjectionFoldFixture(t, map[string]*commonpb.AccountType{"e": {Name: "e", Pattern: "e:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}})
	logs := []*commonpb.Log{
		projectionFoldLog(10, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RemovedAccountType{RemovedAccountType: &commonpb.RemovedAccountTypeLog{Name: "e"}}}),
		projectionFoldLog(11, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AddedAccountType{AddedAccountType: &commonpb.AddedAccountTypeLog{AccountType: &commonpb.AccountType{Name: "e", Pattern: "e:{id}"}}}}),
		projectionFoldLog(12, postingPayload("world", "e:one", "", 1)),
		projectionFoldLog(13, postingPayload("world", "e:one", "", 1)),
	}
	require.NoError(t, f.processLogs(projectionFoldEntry(10), logs, nil))
	key := domain.AccountKey{LedgerName: "ledger", Account: "e:one"}
	require.Equal(t, uint64(10), f.rows[key].GetBirthSequence(), "selection uses the chart at the address's first touch")
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, f.rows[key].GetPersistence())
	require.Equal(t, uint64(1), f.rows[key].GetVolumeCount())
}

func TestCandidateFirstUsageSurvivesTransientOrdersUntilClosure(t *testing.T) {
	t.Parallel()
	for _, closeAndRefund := range []bool{false, true} {
		t.Run(strconv.FormatBool(closeAndRefund), func(t *testing.T) {
			t.Parallel()
			f := newProjectionFoldFixture(t, map[string]*commonpb.AccountType{"e": {Name: "e", Pattern: "e:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT}})
			transaction := func(sequence uint64, source, destination string, timestamp uint64) *commonpb.Log {
				log := projectionFoldLog(sequence, postingPayload(source, destination, "", 5))
				log.GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().Timestamp = &commonpb.Timestamp{Data: timestamp}

				return log
			}
			logs := []*commonpb.Log{
				transaction(10, "world", "e:one", 50),
				transaction(11, "e:one", "world", 50),
				projectionFoldLog(12, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RemovedAccountType{RemovedAccountType: &commonpb.RemovedAccountTypeLog{Name: "e"}}}),
				projectionFoldLog(13, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AddedAccountType{AddedAccountType: &commonpb.AddedAccountTypeLog{AccountType: &commonpb.AccountType{Name: "e", Pattern: "e:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}}}),
				transaction(14, "world", "e:one", 100),
			}
			birth, firstUsage := uint64(14), uint64(50)
			if closeAndRefund {
				closeLog := transaction(15, "e:one", "world", 120)
				closeLog.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"e:one"}
				logs = append(logs, closeLog, transaction(16, "world", "e:one", 150))
				birth, firstUsage = 16, 150
			}
			require.NoError(t, f.processLogs(projectionFoldEntry(10), logs, nil))
			key := domain.AccountKey{LedgerName: "ledger", Account: "e:one"}
			require.Equal(t, birth, f.rows[key].GetBirthSequence())
			require.Equal(t, firstUsage, f.rows[key].GetFirstUsage().GetData())
		})
	}
}

func TestCandidateClosureRetainsTransientNumericObligation(t *testing.T) {
	t.Parallel()
	f := newProjectionFoldFixture(t, map[string]*commonpb.AccountType{
		"fallback": {Name: "fallback", Pattern: "e:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		"one":      {Name: "one", Pattern: "e:one", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
	})
	metadata := projectionFoldLog(12, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{AccountMetadata: map[string]*commonpb.MetadataMap{"e:one": {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("destination")}}}}}})
	// Pending nonzero transient cells keep metadata visible until they drain.
	drain := projectionFoldLog(13, postingPayload("e:one", "world", "", 5))
	drain.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"e:one"}
	logs := []*commonpb.Log{
		projectionFoldLog(10, postingPayload("world", "e:one", "", 5)),
		projectionFoldLog(11, &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RemovedAccountType{RemovedAccountType: &commonpb.RemovedAccountTypeLog{Name: "one"}}}),
		metadata, drain, projectionFoldLog(14, postingPayload("world", "e:one", "", 3)),
	}
	require.NoError(t, f.processLogs(projectionFoldEntry(10), logs, nil))
	key := domain.AccountKey{LedgerName: "ledger", Account: "e:one"}
	require.Equal(t, uint64(14), f.rows[key].GetBirthSequence())
	require.Equal(t, uint64(1), f.rows[key].GetLiveVolumeCount())
	volume := mustGetVolume(t, f.volumes, domain.NewVolumeKey("ledger", "e:one", "USD", ""))
	require.Equal(t, "3", volume.input.String())
	require.Equal(t, "0", volume.output.String())
}
