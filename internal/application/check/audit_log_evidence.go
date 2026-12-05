package check

import (
	"encoding/binary"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

const (
	replayPrefixSkipEvidence          = 'S'
	replayPrefixSavedMetadataEvidence = 'A'
)

// The scratch index retains the exact chain-verified order bytes, not any
// fields supplied by the stored log. Separate keys preserve the two folds'
// independent overwrite rules even for an inconsistent audited range.
type auditLogEvidence struct {
	replay *replayStore
	has    [2]bool
}

func auditLogEvidenceKey(prefix byte, seq uint64) [9]byte {
	key := [9]byte{prefix}
	binary.BigEndian.PutUint64(key[1:], seq)

	return key
}

func auditLogEvidenceIndex(prefix byte) int {
	if prefix == replayPrefixSkipEvidence {
		return 0
	}

	return 1
}

func (e *auditLogEvidence) record(prefix byte, seq uint64, serializedOrder []byte) error {
	if e.replay == nil {
		return nil
	}
	key := auditLogEvidenceKey(prefix, seq)
	if err := e.replay.putPoint(key[:], serializedOrder); err != nil {
		return fmt.Errorf("writing audit evidence for log %d: %w", seq, err)
	}
	e.has[auditLogEvidenceIndex(prefix)] = true

	return nil
}

func (e *auditLogEvidence) read(prefix byte, seq uint64) (*raftcmdpb.LedgerScopedOrder, error) {
	if !e.has[auditLogEvidenceIndex(prefix)] {
		return nil, nil
	}
	key := auditLogEvidenceKey(prefix, seq)
	data, found, err := e.replay.getPoint(key[:])
	if err != nil {
		return nil, fmt.Errorf("reading audit evidence for log %d: %w", seq, err)
	}
	if !found {
		return nil, nil
	}

	var order raftcmdpb.Order
	if err := order.UnmarshalVT(data); err != nil {
		return nil, fmt.Errorf("decoding audit evidence for log %d: %w", seq, err)
	}
	ls := order.GetLedgerScoped()
	if ls == nil {
		return nil, fmt.Errorf("audit evidence for log %d is missing a ledger order", seq)
	}

	return ls, nil
}

func hasSavedMetadataEvidence(ls *raftcmdpb.LedgerScopedOrder) bool {
	return ls.GetApply().GetAddMetadata() != nil || ls.GetMirrorIngest().GetEntry().GetSavedMetadata() != nil
}

func savedMetadataEvidence(ls *raftcmdpb.LedgerScopedOrder) *commonpb.SavedMetadata {
	if am := ls.GetApply().GetAddMetadata(); am != nil {
		return &commonpb.SavedMetadata{Target: am.GetTarget(), Metadata: am.GetMetadata()}
	}
	sm := ls.GetMirrorIngest().GetEntry().GetSavedMetadata()
	if sm == nil {
		return nil
	}

	return &commonpb.SavedMetadata{Target: sm.GetTarget(), Metadata: sm.GetMetadata()}
}
