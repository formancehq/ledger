package check

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const replayPrefixMirrorHighWater = 'W'

func (s *chainBoundState) observeMirrorHighWater(ledger string, seq uint64) error {
	if s.logEvidence.replay == nil || seq == 0 {
		return nil
	}
	key := replayKey(replayPrefixMirrorHighWater, []byte(ledger))
	// Keep mirror boundaries in ordered storage for the two-way join.
	tree := s.logEvidence.replay.db
	value, found, err := tree.Get(key)
	if err != nil {
		return err
	}
	if found {
		if len(value) != 8 {
			return errors.New("invalid audit-derived mirror boundary")
		}
		if binary.BigEndian.Uint64(value) >= seq {
			return nil
		}
	}
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], seq)

	return tree.Set(key, encoded[:])
}

// Compare stored mirror boundaries against the maximum audited position in
// ledger key order. Both missing and surplus rows can affect future ingestion.
func (c *Checker) compareMirrorV2LogID(
	ctx context.Context,
	reader dal.PebbleReader,
	replay *replayStore,
	callback func(*servicepb.CheckStoreEvent),
) (retErr error) {
	live, err := c.attrs.Boundary.NewOrderedStreamingIter(primaryOrderedReader{reader}, nil)
	if err != nil {
		return fmt.Errorf("opening stored mirror boundaries: %w", err)
	}
	defer func() { retErr = errors.Join(retErr, live.Close()) }()
	audit := replay.newPrefixIter(replayPrefixMirrorHighWater)
	defer func() { retErr = errors.Join(retErr, audit.Close()) }()

	for hasLive, hasAudit := live.Next(), audit.First(); ; {
		if err := errors.Join(ctx.Err(), live.Err(), audit.Error()); err != nil {
			return err
		}
		if !hasLive && !hasAudit {
			return nil
		}
		if hasLive && (len(live.Entry().CanonicalKey) == 0 || live.Entry().Value == nil) {
			hasLive = live.Next()

			continue
		}

		takeLive, takeAudit := hasLive, hasAudit
		if hasLive && hasAudit {
			order := bytes.Compare(live.Entry().CanonicalKey, audit.Key()[1:])
			takeLive, takeAudit = order <= 0, order >= 0
		}
		var (
			name                      string
			storedV2Log, maxAuditedV2 uint64
		)
		if takeLive {
			entry := live.Entry()
			name = string(entry.CanonicalKey)
			storedV2Log = entry.Value.GetLastMirrorV2LogId()
		}
		if takeAudit {
			name = string(audit.Key()[1:])
			value, err := audit.ValueAndErr()
			if err != nil {
				return fmt.Errorf("reading audit-derived mirror boundary for %q: %w", name, err)
			}
			if len(value) != 8 {
				return fmt.Errorf("invalid audit-derived mirror boundary for %q", name)
			}
			maxAuditedV2 = binary.BigEndian.Uint64(value)
		}
		var deleted bool
		if !takeLive {
			life, err := replay.ledgerLife(name)
			if err != nil {
				return err
			}
			deleted = life&ledgerDeleted != 0
		}
		if storedV2Log != maxAuditedV2 && !deleted {
			detail := "the idempotent-replay high-water mark diverges from the audit chain"
			if !takeLive {
				detail = "the ledger has audited MirrorIngest orders but no stored boundary row (last_mirror_v2_log_id lost)"
			}
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_MIRROR_V2LOGID_MISMATCH,
				fmt.Sprintf("stored last_mirror_v2_log_id %d does not equal max audited MirrorIngest v2_log_id %d for ledger %q: %s",
					storedV2Log, maxAuditedV2, name, detail),
				0, name, "", ""))
		}
		if takeLive {
			hasLive = live.Next()
		}
		if takeAudit {
			hasAudit = audit.Next()
		}
	}
}
