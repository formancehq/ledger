package check

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
)

const (
	auditStreamLedger = "ledger"
	auditStreamField  = "status"
)

func auditExpectationStreamFixture(t *testing.T) (*dal.Store, *attributes.Attributes) {
	t.Helper()
	machine, store, attrs := newFSMPurgeMachine(t)
	meta := map[string]string{auditStreamField: "committed"}
	applyFSMPurgeProposal(t, machine, store, attrs, 1, createLedgerOrder(auditStreamLedger))
	applyFSMPurgeProposal(t, machine, store, attrs, 2,
		saveAccountMetadataOrder(auditStreamLedger, "users:first", meta),
		saveAccountMetadataOrder(auditStreamLedger, "users:second", meta),
	)
	applyFSMPurgeProposal(t, machine, store, attrs, 3,
		saveAccountMetadataOrder(auditStreamLedger, "users:third", meta),
		saveAccountMetadataOrder(auditStreamLedger, "users:fourth", meta),
	)
	require.Empty(t, runFSMPurgeCheck(t, store, attrs), "healthy fixture")

	return store, attrs
}

func auditStreamMetadataKey(account string) []byte {
	return (domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: auditStreamLedger, Account: account},
		Key:        auditStreamField,
	}).Bytes()
}

func readAuditStreamMetadataLog(t *testing.T, reader dal.PebbleReader, seq uint64, account string) *commonpb.Log {
	t.Helper()
	log, err := query.ReadLogBySequence(t.Context(), reader, seq)
	require.NoError(t, err)
	require.Equal(t, account, log.GetPayload().GetApply().GetLog().GetData().GetSavedMetadata().GetTarget().GetAccount().GetAddr())

	return log
}

func withAuditStreamReader(t *testing.T, store *dal.Store, read func(dal.PebbleReader)) {
	t.Helper()
	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	read(reader)
}

func TestAuditExpectationStreamAlignsAfterMissingLiveLogs(t *testing.T) {
	t.Parallel()
	store, attrs := auditExpectationStreamFixture(t)

	var log *commonpb.Log
	withAuditStreamReader(t, store, func(reader dal.PebbleReader) {
		log = readAuditStreamMetadataLog(t, reader, 4, "users:third")
	})
	log.GetPayload().GetApply().GetLog().GetData().GetSavedMetadata().Metadata[auditStreamField] = commonpb.NewStringValue("edited")

	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	// Lose a log before an intact row and another at the tail. Delete their
	// projections too to detect accidental replay of a missing stored row.
	require.NoError(t, batch.DeleteKey(logRowKey(2)))
	require.NoError(t, attrs.Metadata.Delete(batch, auditStreamMetadataKey("users:first")))
	require.NoError(t, batch.SetProto(logRowKey(4), log))
	require.NoError(t, batch.DeleteKey(logRowKey(5)))
	require.NoError(t, attrs.Metadata.Delete(batch, auditStreamMetadataKey("users:fourth")))
	require.NoError(t, batch.SetProto(logRowKey(6), &commonpb.Log{Sequence: 6}))
	require.NoError(t, batch.Commit())

	findings := runFSMPurgeCheck(t, store, attrs)
	gap := errorsOfType(findings, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SEQUENCE_GAP)
	require.Len(t, gap, 2, "interior and tail gaps: %v", findings)
	require.Equal(t, uint64(2), gap[0].GetLogSequence())
	require.Equal(t, uint64(5), gap[1].GetLogSequence())
	payload := errorsOfType(findings, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_PAYLOAD_MISMATCH)
	require.Len(t, payload, 1, "compare the edited row without misaligning the intact rows: %v", findings)
	require.Equal(t, uint64(4), payload[0].GetLogSequence())
	unaudited := errorsOfType(findings, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_UNAUDITED)
	require.Len(t, unaudited, 1, "a surplus row has no expectation: %v", findings)
	require.Equal(t, uint64(6), unaudited[0].GetLogSequence())
	require.Len(t, findings, 4, "replay uses the audited payload for the edited row and skips missing rows")
}

func auditCascadeFixture(t *testing.T, descendants int) (*dal.Store, *attributes.Attributes, *commonpb.Log) {
	t.Helper()
	machine, store, attrs := newFSMPurgeMachine(t)
	revokeIndex := uint64(descendants + 2)
	publicKey := make([]byte, 32)
	applyFSMPurgeProposal(t, machine, store, attrs, 1, registerSigningKeyOrder("root", publicKey, ""))
	for i := range descendants {
		applyFSMPurgeProposal(t, machine, store, attrs, uint64(i+2),
			registerSigningKeyOrder(fmt.Sprintf("child-%04d", i), publicKey, "root"))
	}
	applyFSMPurgeProposal(t, machine, store, attrs, revokeIndex, revokeSigningKeyOrder("root", true))
	require.Empty(t, runFSMPurgeCheck(t, store, attrs), "healthy cascade")

	var log *commonpb.Log
	withAuditStreamReader(t, store, func(reader dal.PebbleReader) {
		entry, err := query.ReadAuditEntry(t.Context(), reader, revokeIndex)
		require.NoError(t, err)
		log, err = query.ReadLogBySequence(t.Context(), reader, entry.GetSuccess().GetMaxLogSequence())
		require.NoError(t, err)
	})

	return store, attrs, log
}

func TestAuditExpectationStreamChecksCascadeDescendantOrder(t *testing.T) {
	t.Parallel()

	const descendants = 256
	store, attrs, log := auditCascadeFixture(t, descendants)
	ids := log.GetPayload().GetRevokeSigningKey().GetCascadedKeyIds()
	require.Len(t, ids, descendants)
	require.Equal(t, "child-0000", ids[0])
	require.Equal(t, "child-0255", ids[descendants-1])
	// A permutation leaves the root, element count and final key set intact.
	ids[0], ids[descendants-1] = ids[descendants-1], ids[0]
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	require.NoError(t, batch.SetProto(logRowKey(log.GetSequence()), log))
	require.NoError(t, batch.Commit())

	findings := runFSMPurgeCheck(t, store, attrs)
	require.Len(t, findings, 1)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_PAYLOAD_MISMATCH, findings[0].GetErrorType())
	require.Equal(t, log.GetSequence(), findings[0].GetLogSequence())
}

func TestAuditExpectationStreamChecksSplitSigningLog(t *testing.T) {
	t.Parallel()

	store, attrs, original := auditCascadeFixture(t, 1536)
	sequence := original.GetSequence()
	checker := NewChecker(store, attrs, logging.Testing())
	check := func() ([]*servicepb.CheckStoreError, error) {
		var findings []*servicepb.CheckStoreError
		err := checker.Check(t.Context(), func(event *servicepb.CheckStoreEvent) {
			if finding := event.GetError(); finding != nil {
				findings = append(findings, finding)
			}
		})

		return findings, err
	}
	write := func(fn func(*dal.WriteSession)) {
		t.Helper()
		batch := store.OpenWriteSession()
		defer func() { require.NoError(t, batch.Cancel()) }()
		fn(batch)
		require.NoError(t, batch.Commit())
	}
	stage := func(batch *dal.WriteSession, seq uint64, log *commonpb.Log) ([]byte, [][]byte) {
		t.Helper()
		var keys [][]byte
		marker, err := logrecord.StageSigningCascade(seq, log, func(key, value []byte) error {
			keys = append(keys, key)

			return batch.SetBytes(key, value)
		})
		require.NoError(t, err)
		require.Greater(t, len(keys), 1)

		return marker, keys
	}

	tampered := original.CloneVT()
	ids := tampered.GetPayload().GetRevokeSigningKey().GetCascadedKeyIds()
	ids[0], ids[len(ids)-1] = ids[len(ids)-1], ids[0]
	write(func(batch *dal.WriteSession) { require.NoError(t, batch.SetProto(logRowKey(sequence), tampered)) })
	legacy, err := check()
	require.NoError(t, err)
	require.Len(t, legacy, 1)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_PAYLOAD_MISMATCH, legacy[0].GetErrorType())

	write(func(batch *dal.WriteSession) {
		marker, _ := stage(batch, sequence, original)
		require.NoError(t, batch.SetBytes(logRowKey(sequence), marker))
	})
	_, err = check()
	require.ErrorContains(t, err, "not supported by the published storage layout")

	write(func(batch *dal.WriteSession) {
		require.NoError(t, batch.PublishFragmentedStorage())
	})
	clean, err := check()
	require.NoError(t, err)
	require.Empty(t, clean)

	var keys [][]byte
	write(func(batch *dal.WriteSession) {
		var marker []byte
		marker, keys = stage(batch, sequence, tampered)
		require.NoError(t, batch.SetBytes(logRowKey(sequence), marker))
	})
	split, err := check()
	require.NoError(t, err)
	require.Len(t, split, 1)
	require.True(t, legacy[0].EqualVT(split[0]))

	write(func(batch *dal.WriteSession) { require.NoError(t, batch.DeleteKey(keys[len(keys)-1])) })
	_, err = check()
	require.ErrorContains(t, err, "incomplete signing log")

	write(func(batch *dal.WriteSession) {
		marker, _ := stage(batch, sequence, original)
		require.NoError(t, batch.SetBytes(logRowKey(sequence), marker))
		_, _ = stage(batch, sequence+1, original) // No primary log claims these fragments.
	})
	_, err = check()
	require.ErrorContains(t, err, "orphaned signing fragments")
}

func TestAuditExpectationStreamKeepsOnlyVerifiedPrefix(t *testing.T) {
	t.Parallel()
	store, attrs := auditExpectationStreamFixture(t)

	var prefix, suffix *commonpb.Log
	var broken *auditpb.AuditEntry
	withAuditStreamReader(t, store, func(reader dal.PebbleReader) {
		prefix = readAuditStreamMetadataLog(t, reader, 3, "users:second")
		suffix = readAuditStreamMetadataLog(t, reader, 4, "users:third")
		var err error
		broken, err = query.ReadAuditEntry(t.Context(), reader, 3)
		require.NoError(t, err)
		require.Equal(t, suffix.GetSequence(), broken.GetSuccess().GetMinLogSequence())
	})

	value := commonpb.NewStringValue("edited")
	prefix.GetPayload().GetApply().GetLog().GetData().GetSavedMetadata().Metadata[auditStreamField] = value
	suffix.GetPayload().GetApply().GetLog().GetData().GetSavedMetadata().Metadata[auditStreamField] = value
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	require.NoError(t, batch.SetProto(logRowKey(prefix.GetSequence()), prefix))
	require.NoError(t, batch.SetProto(logRowKey(suffix.GetSequence()), suffix))
	_, err := attrs.Metadata.Set(batch, auditStreamMetadataKey("users:third"), value)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	broken.Timestamp.Data++
	rewriteAuditEntry(t, store, broken, nil)

	var events []string
	checker := NewChecker(store, attrs, logging.Testing())
	require.NoError(t, checker.Check(t.Context(), func(event *servicepb.CheckStoreEvent) {
		if progress := event.GetProgress(); progress != nil {
			require.Equal(t, uint64(5), progress.GetLogsChecked())
			events = append(events, "progress")

			return
		}

		finding := event.GetError()
		switch finding.GetErrorType() {
		case servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH:
			require.Contains(t, finding.GetMessage(), "audit hash chain broken at sequence 3")
			events = append(events, "hash break")
		case servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_PAYLOAD_MISMATCH:
			require.Equal(t, prefix.GetSequence(), finding.GetLogSequence(), "only the verified prefix has an expected payload")
			events = append(events, "prefix mismatch")
		case servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_LOG_VERIFICATION_INCOMPLETE:
			events = append(events, "incomplete bounds")
		case servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_SIGNING_VERIFICATION_INCOMPLETE:
			events = append(events, "incomplete signing")
		default:
			t.Errorf("unexpected finding after a hash break: %v", finding)
		}
	}))
	require.Equal(t, []string{"hash break", "prefix mismatch", "progress", "incomplete bounds", "incomplete signing"}, events)
}
