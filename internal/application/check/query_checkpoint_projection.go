package check

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const replayPrefixQueryCheckpoint = 'q'

func replayCheckpointKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{replayPrefixQueryCheckpoint}, id)
}

func (s *replayStore) saveCheckpoint(id uint64, checkpoint *commonpb.CreatedQueryCheckpointLog) error {
	data, err := checkpoint.MarshalVT()
	if err != nil {
		return fmt.Errorf("encoding replay query checkpoint %d: %w", id, err)
	}
	if err := s.db.Set(replayCheckpointKey(id), data); err != nil {
		return fmt.Errorf("saving replay query checkpoint %d: %w", id, err)
	}

	return nil
}

func (s *replayStore) deleteCheckpoint(id uint64) error {
	if err := s.db.Delete(replayCheckpointKey(id)); err != nil {
		return fmt.Errorf("deleting replay query checkpoint %d: %w", id, err)
	}

	return nil
}

func compareQueryCheckpoints(
	ctx context.Context,
	reader dal.PebbleReader,
	replay *replayStore,
	callback func(*servicepb.CheckStoreEvent),
) error {
	emit := func(msg string) {
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_QUERY_CHECKPOINT_MISMATCH, msg, 0, "", "", ""))
	}

	return replayRowJoin(ctx, reader, []byte{dal.ZoneGlobal, dal.SubGlobQueryCheckpoint}, replay, replayPrefixQueryCheckpoint,
		func(key []byte, stored, derived *[]byte) error {
			if len(key) != 8 {
				return fmt.Errorf("malformed query checkpoint key suffix (len %d): % x", len(key), key)
			}
			id := binary.BigEndian.Uint64(key)
			var row raftcmdpb.QueryCheckpointState
			if stored != nil {
				// Decode even a surplus row: corrupted bytes are an
				// incomplete scan, not only an unexpected identity.
				if err := row.UnmarshalVT(*stored); err != nil {
					return fmt.Errorf("decoding stored query checkpoint %d: %w", id, err)
				}
			}

			switch {
			case derived == nil:
				emit(fmt.Sprintf("stored query checkpoint %d is not justified by the audit chain (no CreatedQueryCheckpoint, or a later DeletedQueryCheckpoint)", id))
			case stored == nil:
				emit(fmt.Sprintf("audit chain has live query checkpoint %d but no stored row (lost or dropped projection)", id))
			default:
				var want commonpb.CreatedQueryCheckpointLog
				if err := want.UnmarshalVT(*derived); err != nil {
					return fmt.Errorf("decoding replay query checkpoint %d: %w", id, err)
				}
				if pid := row.GetCheckpointId(); pid != id {
					emit(fmt.Sprintf("stored query checkpoint keyed %d carries a mismatched payload checkpoint_id %d (corrupted row)", id, pid))
				}
				if row.GetMaxSequence() != want.GetMaxSequence() {
					emit(fmt.Sprintf("query checkpoint %d max_sequence %d does not match the audit chain %d", id, row.GetMaxSequence(), want.GetMaxSequence()))
				}
				if row.GetCreatedAt().GetData() != want.GetCreatedAt().GetData() {
					emit(fmt.Sprintf("query checkpoint %d created_at %d does not match the audit chain %d", id, row.GetCreatedAt().GetData(), want.GetCreatedAt().GetData()))
				}
				if row.GetAppliedIndex() != want.GetAppliedIndex() {
					emit(fmt.Sprintf("query checkpoint %d applied_index %d does not match the audit chain %d", id, row.GetAppliedIndex(), want.GetAppliedIndex()))
				}
			}

			return nil
		})
}
