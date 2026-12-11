package state

import (
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// applyBackupOrderWithPhysicalExclusion dispatches a backup lifecycle order
// against the FSM-managed BackupJobsState. The capability flag selects the
// physical-destination exclusion rule for Start; replay of unmarked orders
// retains the released destination-key semantics.
func (fsm *Machine) applyBackupOrderWithPhysicalExclusion(batch *dal.WriteSession, raftIndex uint64, kind raftcmdpb.BackupKind, order *raftcmdpb.BackupOrder, physicalExclusion bool) error {
	switch op := order.GetOp().(type) {
	case *raftcmdpb.BackupOrder_Start:
		return fsm.dispatchBackupStart(batch, raftIndex, kind, op.Start, physicalExclusion)
	case *raftcmdpb.BackupOrder_Complete:
		return fsm.dispatchBackupComplete(batch, raftIndex, op.Complete)
	case *raftcmdpb.BackupOrder_PublishIntent:
		return fsm.Registry.BackupJobs.PublishIntent(batch, op.PublishIntent)
	case *raftcmdpb.BackupOrder_Fail:
		return fsm.dispatchBackupFail(batch, raftIndex, op.Fail)
	case nil:
		// An empty oneof reaches the apply path only if the orchestrator
		// emitted a malformed proposal — every builder in this package
		// sets exactly one Op — or a foreign producer skipped the oneof.
		// Per CLAUDE.md invariant #7 the impossible-by-design case fails
		// loudly rather than silently no-op, since a silent skip on the
		// FSM apply path would desync nodes against a hypothetical future
		// producer that did emit such a payload.
		return errors.New("invariant: backup order with nil op (every builder must set exactly one kind)")
	default:
		return fmt.Errorf("backup order: unknown op type %T", op)
	}
}

func (fsm *Machine) dispatchBackupStart(batch *dal.WriteSession, raftIndex uint64, kind raftcmdpb.BackupKind, start *raftcmdpb.BackupOrderStart, physicalExclusion bool) error {
	_, ok, err := fsm.Registry.BackupJobs.StartWithPhysicalExclusion(batch, raftIndex, kind, start, physicalExclusion)
	if err != nil {
		// Destination-busy or job_id-collision: business rejections,
		// passed through verbatim. Other errors (Pebble write,
		// marshalling) bubble up as FSM-fatal because the apply cannot
		// proceed in a consistent state.
		if errors.Is(err, ErrBackupInProgress) || errors.Is(err, ErrBackupJobIDCollision) {
			return err
		}

		return err
	}

	if !ok {
		// Defensive: Start returns (job, false, sentinel) when rejected,
		// never (job, false, nil).
		return ErrBackupInProgress
	}

	return nil
}

func (fsm *Machine) dispatchBackupComplete(batch *dal.WriteSession, raftIndex uint64, complete *raftcmdpb.BackupOrderComplete) error {
	if _, err := fsm.Registry.BackupJobs.Complete(batch, raftIndex, complete, fsm.backupHistoryLimit()); err != nil {
		return err
	}

	return nil
}

func (fsm *Machine) dispatchBackupFail(batch *dal.WriteSession, raftIndex uint64, fail *raftcmdpb.BackupOrderFail) error {
	if _, err := fsm.Registry.BackupJobs.Fail(batch, raftIndex, fail, fsm.backupHistoryLimit()); err != nil {
		return err
	}

	return nil
}

func (fsm *Machine) backupHistoryLimit() uint64 {
	return effectiveBackupHistoryLimit(fsm.State.ClusterPolicy.GetBackupHistoryLimit())
}
