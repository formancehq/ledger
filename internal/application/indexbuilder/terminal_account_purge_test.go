package indexbuilder

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestTerminalAccountPurgeRemovesMetadataAtPinAcrossVersions(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	const ledger, account, key = "test", "accounts:a", "status"
	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, key)
	canonical := indexes.Canonical(id)
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[canonical] = &commonpb.Index{Id: id}
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{
		ledger: {canonical: {CurrentVersion: 1, PendingVersion: 2, HighWater: 2}},
	}
	encoded := readstore.EncodeMetadataValue(nil, commonpb.NewStringValue("open"))
	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(10)
	for _, version := range []uint32{1, 2} {
		reverse := readstore.AccountReverseMapKeyV(b.kb, ledger, account, key, version)
		require.NoError(t, b.wb.ReplaceMetadataIndexV(b.kb, reverse, ledger, readstore.NamespaceAccount, key,
			version, encoded, nil, []byte(account)))
	}
	b.wb.SetEventSequence(20)
	require.NoError(t, b.indexPurgedAccounts(cfg, ledger, []string{account}))
	require.NoError(t, b.wb.Flush())

	for _, version := range []uint32{1, 2} {
		prefix := append(readstore.MetadataIndexPrefixV(dal.NewKeyBuilder(), ledger, readstore.NamespaceAccount, key, version), encoded...)
		require.Equal(t, []string{account}, metadataMembersAtPin(t, b, prefix, 19))
		require.Empty(t, metadataMembersAtPin(t, b, prefix, 20))
		exists := readstore.EntityExistsNonNullPrefixV(dal.NewKeyBuilder(), ledger, readstore.NamespaceAccount, key, version)
		require.Equal(t, []string{account}, metadataMembersAtPin(t, b, exists, 19))
		require.Empty(t, metadataMembersAtPin(t, b, exists, 20))
		_, closer, err := b.readStore.DB().Get(readstore.AccountReverseMapKeyV(b.kb, ledger, account, key, version))
		require.ErrorIs(t, err, pebble.ErrNotFound)
		if closer != nil {
			require.NoError(t, closer.Close())
		}
	}
}

func metadataMembersAtPin(t *testing.T, b *Builder, prefix []byte, pin uint64) []string {
	t.Helper()
	it, err := readstore.NewEventResolveIterator(b.readStore.DB(), prefix, pin)
	require.NoError(t, err)
	defer it.Close()
	var out []string
	for it.Next() {
		out = append(out, string(it.Current()))
	}
	require.NoError(t, it.Err())

	return out
}

func TestTerminalAccountPurgeSuppressesSameLogMetadataAdd(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "status")
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[indexes.Canonical(id)] = &commonpb.Index{Id: id}
	excluded := &postingExclusions{purgedAccounts: map[string]struct{}{"accounts:a": {}}}
	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(20)
	payload := &commonpb.LedgerLogPayload_SavedMetadata{SavedMetadata: &commonpb.SavedMetadata{
		Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "accounts:a"}}},
		Metadata: map[string]*commonpb.MetadataValue{"status": commonpb.NewStringValue("new")},
	}}
	require.NoError(t, b.indexPayload(b.kb, cfg, "test", payload, excluded))
	metadata := map[string]*commonpb.MetadataValue{"status": commonpb.NewStringValue("new")}
	require.NoError(t, b.indexPayload(b.kb, cfg, "test", &commonpb.LedgerLogPayload_AccountMetadataUpdated{
		AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{AccountMetadata: map[string]*commonpb.MetadataMap{
			"accounts:a": {Values: metadata},
		}},
	}, excluded))
	require.NoError(t, b.indexPayload(b.kb, cfg, "test", &commonpb.LedgerLogPayload_CreatedTransaction{
		CreatedTransaction: &commonpb.CreatedTransaction{
			Transaction: &commonpb.Transaction{Id: 1},
			AccountMetadata: map[string]*commonpb.MetadataMap{
				"accounts:a": {Values: metadata},
			},
		},
	}, excluded))
	require.NoError(t, b.indexPurgedAccounts(cfg, "test", []string{"accounts:a"}))
	require.NoError(t, b.wb.Flush())
	encoded := readstore.EncodeMetadataValue(nil, commonpb.NewStringValue("new"))
	prefix := append(readstore.MetadataIndexPrefixV(dal.NewKeyBuilder(), "test", readstore.NamespaceAccount, "status", 1), encoded...)
	require.Empty(t, metadataMembersAtPin(t, b, prefix, 20))
}

func TestTerminalAccountPurgeGenericReplayMetadataOnly(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "status")
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[indexes.Canonical(id)] = &commonpb.Index{Id: id}
	proposals := newTestAppliedProposalSync(testAppliedProposal(1, 10, 20, "test"))
	b.initBatch(b.readStore.NewBatch())
	b.seedBatchSchema(t)
	first := makeSavedAccountMetadataLog(10, "test", "accounts:a", "status", "old")
	require.NoError(t, b.indexLogEntry(cfg, first, proposals))
	purge := makeSavedAccountMetadataLog(20, "test", "accounts:a", "status", "new")
	purge.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"accounts:a"}
	require.NoError(t, b.indexLogEntry(cfg, purge, proposals))
	require.NoError(t, proposals.err())
	require.NoError(t, b.wb.Flush())
	old := readstore.EncodeMetadataValue(nil, commonpb.NewStringValue("old"))
	oldPrefix := append(readstore.MetadataIndexPrefixV(dal.NewKeyBuilder(), "test", readstore.NamespaceAccount, "status", 1), old...)
	require.Equal(t, []string{"accounts:a"}, metadataMembersAtPin(t, b, oldPrefix, 19))
	require.Empty(t, metadataMembersAtPin(t, b, oldPrefix, 20))
	newValue := readstore.EncodeMetadataValue(nil, commonpb.NewStringValue("new"))
	newPrefix := append(readstore.MetadataIndexPrefixV(dal.NewKeyBuilder(), "test", readstore.NamespaceAccount, "status", 1), newValue...)
	require.Empty(t, metadataMembersAtPin(t, b, newPrefix, 20))
}

func TestTerminalAccountPurgeMetadataBackfillAfterClosure(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	const ledger, account, key = "test", "clearing:a", "status"
	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, key)
	persistLedgerAndIndexRegistry(t, b, ledger, id)
	persistLedgerHistory(t, b, ledger, ledgerHistoryNonEmpty)

	writeLogToFSM(t, b, makeSavedAccountMetadataLog(1, ledger, account, key, "old"))
	purge := makeSavedAccountMetadataLog(2, ledger, account, key, "closing")
	purge.GetPayload().GetApply().GetLog().PurgedAccounts = []string{account}
	writeLogToFSM(t, b, purge)

	b.initBatch(b.readStore.NewBatch())
	require.NoError(t, b.handleCreatedIndexLog(ledger, &commonpb.CreatedIndexLog{Id: id}))
	require.NoError(t, b.wb.Flush())
	require.Len(t, b.backfillTasks, 1)
	task := b.backfillTasks[0]
	require.NoError(t, b.processBackfill(t.Context(), make(chan struct{}), task, time.Now().Add(time.Hour)))
	require.Equal(t, uint64(2), task.cursor)
	require.NoError(t, b.completeBackfill(task))

	version := mustReadVersionState(t, b, ledger, indexes.Canonical(id)).CurrentVersion
	require.NotZero(t, version)
	encoded := readstore.EncodeMetadataValue(nil, commonpb.NewStringValue("old"))
	kb := dal.NewKeyBuilder()
	prefix := append(readstore.MetadataIndexPrefixV(kb, ledger, readstore.NamespaceAccount, key, version), encoded...)
	require.Equal(t, []string{account}, metadataMembersAtPin(t, b, prefix, 1))
	require.Empty(t, metadataMembersAtPin(t, b, prefix, 2))
	exists := readstore.EntityExistsNonNullPrefixV(kb, ledger, readstore.NamespaceAccount, key, version)
	require.Equal(t, []string{account}, metadataMembersAtPin(t, b, exists, 1))
	require.Empty(t, metadataMembersAtPin(t, b, exists, 2))
	_, closer, err := b.readStore.DB().Get(readstore.AccountReverseMapKeyV(kb, ledger, account, key, version))
	if closer != nil {
		require.NoError(t, closer.Close())
	}
	require.ErrorIs(t, err, pebble.ErrNotFound)
}

func TestDropAccountAssetIndexPurgesBothMembershipKeyspaces(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	const ledger, other, account = "test", "other", "accounts:a"
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET)
	b.indexConfig[ledger] = acctAssetConfig()
	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(1)
	for _, name := range []string{ledger, other} {
		require.NoError(t, b.writeAccountByAssetDedup(b.kb, name, account, "", "USD", 2, readstore.IndexEventAdd, true))
	}
	require.NoError(t, b.wb.Flush())

	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(2)
	require.NoError(t, b.writeAccountByAssetDedup(b.kb, ledger, account, "RED", "USD", 2, readstore.IndexEventAdd, true))
	require.NoError(t, b.handleDroppedIndexLog(b.kb, ledger, &commonpb.DroppedIndexLog{Id: id}))
	cells, err := b.wb.LiveAssetCells(b.readStore.DB(), ledger, account, 2)
	require.NoError(t, err)
	require.Empty(t, cells, "drop must mask both committed and buffered reverse rows")
	b.wb.SetEventSequence(3)
	require.NoError(t, b.indexPurgedAccounts(b.indexConfig[ledger], ledger, []string{account}))
	require.NoError(t, b.wb.Flush())

	for _, zone := range []byte{readstore.PrefixAccountByAsset, readstore.PrefixAssetByAccount} {
		prefix := func(name string) []byte {
			return dal.NewKeyBuilder().PutByte(zone).PutLedgerNameFixed(name).Consume()
		}
		require.Zero(t, countReadstorePrefix(t, b, prefix(ledger)))
		require.Equal(t, 1, countReadstorePrefix(t, b, prefix(other)))
	}
}

func TestTerminalAccountPurgeFastPostingBackfillMetadataOnly(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	const ledger = "test"
	fund := makeCreatedTxLog(1, ledger, 1, []*commonpb.Posting{{Source: "world", Destination: "accounts:a", Asset: "USD/2"}})
	purge := makeSavedAccountMetadataLog(2, ledger, "accounts:a", "status", "closed")
	purge.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"accounts:a"}
	writeLogToFSM(t, b, fund)
	writeLogToFSM(t, b, purge)
	writeAppliedProposalToFSM(t, b, 1, 1, 2)
	cursor, err := query.ReadLastSequence(mustReadHandle(t, b))
	require.NoError(t, err)
	seedCachedLedgerHistory(b, ledger, ledgerHistoryNonEmpty)
	b.initBatch(b.readStore.NewBatch())
	b.wb.SetEventSequence(1)
	require.NoError(t, b.handleCreatedIndexLog(ledger, &commonpb.CreatedIndexLog{
		Id: indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET),
	}))
	require.NoError(t, b.wb.Flush())
	b.backfillBudget = time.Second
	for range 10 {
		if len(b.backfillTasks) == 0 {
			break
		}
		b.processBackfills(context.Background(), make(chan struct{}), cursor)
	}
	require.Empty(t, b.backfillTasks)
	prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), ledger, "USD", 2)
	require.Equal(t, []string{"accounts:a", "world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 1))
	require.Equal(t, []string{"world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 2))
}

func TestTerminalAccountPurgeLiveFoldMetadataOnly(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = DefaultBatchSize
	const ledger = "test"
	b.indexConfig[ledger] = acctAssetConfig()
	writeLogToFSM(t, b, &commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
		CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger},
	}}})
	writeLogToFSM(t, b, makeCreatedTxLog(2, ledger, 1, []*commonpb.Posting{{Source: "world", Destination: "accounts:a", Asset: "USD/2"}}))
	purge := makeSavedAccountMetadataLog(3, ledger, "accounts:a", "status", "closed")
	purge.GetPayload().GetApply().GetLog().PurgedAccounts = []string{"accounts:a"}
	writeLogToFSM(t, b, purge)
	writeAppliedProposalToFSM(t, b, 1, 2, 3)
	cursor, err := b.processLogs(context.Background(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(3), cursor)
	prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), ledger, "USD", 2)
	require.Equal(t, []string{"accounts:a", "world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 2))
	require.Equal(t, []string{"world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 3))
}

// Catch-up does not run event GC. Reusing an address with distinct colors must
// not retain every closed lifetime in the purge enumerator.
func TestTerminalAccountPurgeBoundsPriorLifetimes(t *testing.T) {
	t.Parallel()
	for _, flush := range []bool{false, true} {
		t.Run(fmt.Sprintf("flush=%t", flush), func(t *testing.T) {
			b := newTestBuilderWithStore(t)
			cfg := acctAssetConfig()
			b.initBatch(b.readStore.NewBatch())
			for lifetime := range 128 {
				seq := uint64(lifetime*2 + 1)
				color := fmt.Sprintf("COLOR%c%c", 'A'+rune(lifetime/26), 'A'+rune(lifetime%26))
				b.wb.SetEventSequence(seq)
				require.NoError(t, b.writeAccountByAssetDedup(b.kb, "test", "accounts:a", color, "USD", 2, readstore.IndexEventAdd, true))
				b.wb.SetEventSequence(seq + 1)
				require.NoError(t, b.indexPurgedAccountMembership(cfg, "test", "accounts:a"))
				if flush || lifetime == 127 {
					require.NoError(t, b.wb.Flush())
					prefix := readstore.AssetByAccountPrefix(dal.NewKeyBuilder(), "test", "accounts:a")
					require.Zero(t, countReadstorePrefix(t, b, prefix), "closed lifetime %d must leave no reverse groups", lifetime)
					b.initBatch(b.readStore.NewBatch())
				}
			}
			require.NoError(t, b.wb.Batch().Cancel())
			// The historical query side keeps the earlier membership and closure.
			prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), "test", "USD", 2)
			require.Equal(t, []string{"accounts:a"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 1))
			require.Empty(t, scanAccountByAssetAtPin(t, b.readStore, prefix, 256))
		})
	}
}

func TestTerminalAccountPurgePendingBuildKeepsBackfillContext(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	const ledger, account = "test", "accounts:a"
	id := indexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET)
	canonical := indexes.Canonical(id)
	b.indexVersions = map[string]map[string]readstore.IndexVersionState{ledger: {canonical: {PendingVersion: 1, HighWater: 1}}}
	live := acctAssetConfig()
	task := &backfillTask{ledger: ledger, index: id, bbKey: readstore.BackfillBuiltinKey(ledger, readstore.BackfillKindAcctBuiltin, byte(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET))}
	replay := b.buildBackfillConfig(task)
	fund := func(cfg *ledgerIndexConfig, seq uint64, color string) {
		t.Helper()
		b.wb.SetEventSequence(seq)
		require.NoError(t, b.indexPostingAddressMappings(b.kb, cfg, ledger, seq, "world", account, "USD/2", color, false, false, false, nil))
	}
	closeAccount := func(cfg *ledgerIndexConfig, seq uint64) {
		t.Helper()
		b.wb.SetEventSequence(seq)
		require.NoError(t, b.indexPurgedAccountMembership(cfg, ledger, account))
	}
	b.initBatch(b.readStore.NewBatch())
	fund(replay, 1, "OLD")
	require.NoError(t, b.wb.Flush())
	// A live lifetime closes between the backfill's funding and metadata-only
	// closure batches. It must leave the replay's reverse context intact.
	b.initBatch(b.readStore.NewBatch())
	fund(live, 10, "NEW")
	closeAccount(live, 20)
	require.NoError(t, b.wb.Flush())
	b.initBatch(b.readStore.NewBatch())
	closeAccount(replay, 2)
	require.NoError(t, b.wb.Flush())
	prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), ledger, "USD", 2)
	require.Equal(t, []string{account, "world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 1))
	require.Equal(t, []string{"world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 2))
	b.initBatch(b.readStore.NewBatch())
	fund(replay, 10, "NEW")
	closeAccount(replay, 20)
	require.NoError(t, b.wb.Flush())
	require.Equal(t, []string{account, "world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 10))
	require.Equal(t, []string{"world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 20))
	// After promotion the live stream owns the completed reverse context.
	require.NoError(t, b.completeBackfill(task))
	current, pending := b.versionFor(ledger, canonical)
	require.Equal(t, uint32(1), current)
	require.Zero(t, pending)
	b.initBatch(b.readStore.NewBatch())
	fund(live, 30, "READY")
	closeAccount(live, 40)
	require.NoError(t, b.wb.Flush())
	require.Equal(t, []string{"world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, 40))
}

func TestTerminalAccountPurgePendingMetadataBuildKeepsBackfillContext(t *testing.T) {
	t.Parallel()
	for _, deleted := range []bool{false, true} {
		t.Run(fmt.Sprintf("deleted=%t", deleted), func(t *testing.T) {
			b := newTestBuilderWithStore(t)
			const ledger, account, key = "test", "accounts:a", "status"
			id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, key)
			canonical := indexes.Canonical(id)
			b.indexVersions = map[string]map[string]readstore.IndexVersionState{ledger: {canonical: {PendingVersion: 1, HighWater: 1}}}
			live := newLedgerIndexConfig()
			live.byCanonical[canonical] = &commonpb.Index{Id: id}
			task := &backfillTask{ledger: ledger, index: id, bbKey: backfillBBKey(ledger, id)}
			replay := b.buildBackfillConfig(task)
			proposals := newTestAppliedProposalSync(testAppliedProposal(1, 1, 40, ledger))
			fold := func(cfg *ledgerIndexConfig, seq uint64, value string, purge bool) {
				t.Helper()
				log := makeSavedAccountMetadataLog(seq, ledger, account, key, value)
				if purge {
					if deleted {
						log = makeAcctDeletedMetadataLog(seq, ledger, seq, account, key)
					}
					log.GetPayload().GetApply().GetLog().PurgedAccounts = []string{account}
				}
				b.initBatch(b.readStore.NewBatch())
				require.NoError(t, b.indexLogEntry(cfg, log, proposals))
				require.NoError(t, b.wb.Flush())
			}
			prefix := func(value string) []byte {
				encoded := readstore.EncodeMetadataValue(nil, commonpb.NewStringValue(value))

				return append(readstore.MetadataIndexPrefixV(dal.NewKeyBuilder(), ledger, readstore.NamespaceAccount, key, 1), encoded...)
			}
			exists := readstore.EntityExistsNonNullPrefixV(dal.NewKeyBuilder(), ledger, readstore.NamespaceAccount, key, 1)
			reverse := readstore.AccountReverseMapKeyV(dal.NewKeyBuilder(), ledger, account, key, 1)

			fold(replay, 1, "old", false)
			// The live stream reaches a later lifetime's terminal purge while the
			// ordered backfill still needs this reverse value to close the first one.
			fold(live, 20, "closing", true)
			fold(replay, 2, "closing", true)
			require.Equal(t, []string{account}, metadataMembersAtPin(t, b, prefix("old"), 1))
			require.Empty(t, metadataMembersAtPin(t, b, prefix("old"), 2))
			require.Equal(t, []string{account}, metadataMembersAtPin(t, b, exists, 1))
			require.Empty(t, metadataMembersAtPin(t, b, exists, 2))

			fold(replay, 10, "new", false)
			fold(replay, 20, "closing", true)
			require.Equal(t, []string{account}, metadataMembersAtPin(t, b, prefix("new"), 10))
			require.Empty(t, metadataMembersAtPin(t, b, prefix("new"), 20))
			require.Empty(t, metadataMembersAtPin(t, b, exists, 20))
			_, closer, err := b.readStore.DB().Get(reverse)
			if closer != nil {
				require.NoError(t, closer.Close())
			}
			require.ErrorIs(t, err, pebble.ErrNotFound)

			// Promotion hands reverse bookkeeping back to the live stream.
			require.NoError(t, b.completeBackfill(task))
			current, pending := b.versionFor(ledger, canonical)
			require.Equal(t, uint32(1), current)
			require.Zero(t, pending)
			fold(live, 30, "ready", false)
			fold(live, 40, "closing", true)
			require.Equal(t, []string{account}, metadataMembersAtPin(t, b, prefix("ready"), 30))
			require.Empty(t, metadataMembersAtPin(t, b, prefix("ready"), 40))
			require.Empty(t, metadataMembersAtPin(t, b, exists, 40))
		})
	}
}

func TestTerminalAccountPurgeLiveFoldPreservesRefundMetadata(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.batchSize = DefaultBatchSize
	const ledger, account, key = "test", "accounts:a", "status"
	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, key)
	persistLedgerAndIndexRegistry(t, b, ledger, id)
	cfg := newLedgerIndexConfig()
	cfg.byCanonical[indexes.Canonical(id)] = &commonpb.Index{Id: id}
	b.indexConfig[ledger] = cfg
	writeLogToFSM(t, b, &commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
		CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger},
	}}})
	writeLogToFSM(t, b, makeSavedAccountMetadataLog(2, ledger, account, key, "old"))
	purge := makeSavedAccountMetadataLog(3, ledger, account, key, "closing")
	purge.GetPayload().GetApply().GetLog().PurgedAccounts = []string{account}
	writeLogToFSM(t, b, purge)
	writeLogToFSM(t, b, makeSavedAccountMetadataLog(4, ledger, account, key, "refunded"))
	writeAppliedProposalToFSM(t, b, 1, 2, 4)
	cursor, err := b.processLogs(t.Context(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(4), cursor)
	prefix := func(value string) []byte {
		encoded := readstore.EncodeMetadataValue(nil, commonpb.NewStringValue(value))

		return append(readstore.MetadataIndexPrefixV(dal.NewKeyBuilder(), ledger, readstore.NamespaceAccount, key, 1), encoded...)
	}
	require.Equal(t, []string{account}, metadataMembersAtPin(t, b, prefix("old"), 2))
	require.Empty(t, metadataMembersAtPin(t, b, prefix("old"), 3))
	require.Equal(t, []string{account}, metadataMembersAtPin(t, b, prefix("refunded"), 4))
}

func TestTerminalAccountPurgeSameBatchRefundRestoresAssetMembership(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	const ledger, account = "test", "accounts:a"
	cfg := acctAssetConfig()
	b.initBatch(b.readStore.NewBatch())
	fund := func(seq uint64, color string) {
		t.Helper()
		b.wb.SetEventSequence(seq)
		require.NoError(t, b.indexPostingAddressMappings(b.kb, cfg, ledger, seq,
			"world", account, "USD/2", color, false, false, false, nil))
	}
	fund(1, "OLD")
	b.wb.SetEventSequence(2)
	require.NoError(t, b.indexPurgedAccounts(cfg, ledger, []string{account}))
	fund(3, "NEW")
	b.wb.SetEventSequence(4)
	require.NoError(t, b.indexPurgedAccounts(cfg, ledger, []string{account}))
	fund(5, "FINAL")
	require.NoError(t, b.wb.Flush())
	prefix := readstore.AccountByAssetPrefix(dal.NewKeyBuilder(), ledger, "USD", 2)
	for _, pin := range []uint64{1, 3, 5} {
		require.Equal(t, []string{account, "world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, pin))
	}
	for _, pin := range []uint64{2, 4} {
		require.Equal(t, []string{"world"}, scanAccountByAssetAtPin(t, b.readStore, prefix, pin))
	}
}
