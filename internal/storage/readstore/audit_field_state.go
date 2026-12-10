package readstore

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type AuditFieldRequirement struct {
	Key       byte
	CreatedAt uint64
}

type AuditFieldBuilding struct {
	Key byte
}

func (e *AuditFieldBuilding) Index() string { return "audit:" + AuditFieldName(e.Key) }

func (e *AuditFieldBuilding) Error() string { return e.Index() + " is building" }

func (s *Store) UseRegisteredAuditIndexes() {
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	s.registeredAuditIndexes = true
}

func (s *Store) RegisteredAuditIndexes() bool {
	s.progressMu.Lock()
	defer s.progressMu.Unlock()

	return s.registeredAuditIndexes
}

// CheckAuditFieldRequirements checks the registry incarnation and causal
// certificate through the same snapshot used to read the candidate keys.
func CheckAuditFieldRequirements(reader dal.PebbleGetter, required []AuditFieldRequirement, horizon uint64) (bool, error) {
	covered := true
	for _, field := range required {
		state, err := ReadAuditFieldState(reader, field.Key)
		if err != nil {
			return false, err
		}
		if state.CreatedAt != field.CreatedAt || state.AppliedIndex == 0 {
			return false, &AuditFieldBuilding{Key: field.Key}
		}
		covered = covered && state.AppliedIndex >= horizon
	}

	return covered, nil
}

// WaitForAuditFields aligns already-serving fields without waiting for any
// unrelated field's backfill.
func (s *Store) WaitForAuditFields(ctx context.Context, required []AuditFieldRequirement, horizon uint64) error {
	stop := context.AfterFunc(ctx, s.NotifyProgress)
	defer stop()
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.auditDisabled {
			return ErrAuditProjectionUnavailable
		}
		if s.auditFailed || s.auditRebuilding {
			return ErrAuditProjectionFailed
		}
		ready, err := CheckAuditFieldRequirements(s.db, required, horizon)
		if err != nil || ready {
			return err
		}
		s.progressCond.Wait()
	}
}

// AuditFieldState binds local rows and their Raft certificate to one registry
// incarnation. CreatedAt is the declaration's effective, monotone HLC value.
type AuditFieldState struct {
	CreatedAt    uint64
	Sequence     uint64
	AppliedIndex uint64
}

func auditFieldStateKey(field byte) []byte {
	return []byte{PrefixInternal, SubInternalAuditFieldState, field}
}

func ReadAuditFieldState(reader dal.PebbleGetter, field byte) (AuditFieldState, error) {
	value, closer, err := reader.Get(auditFieldStateKey(field))
	if errors.Is(err, pebble.ErrNotFound) {
		return AuditFieldState{}, nil
	}
	if err != nil {
		return AuditFieldState{}, fmt.Errorf("reading audit field %d progress: %w", field, err)
	}
	defer func() { _ = closer.Close() }()
	if len(value) != 24 {
		return AuditFieldState{}, fmt.Errorf("invalid audit field %d progress length %d", field, len(value))
	}

	return AuditFieldState{
		CreatedAt: binary.BigEndian.Uint64(value[:8]), Sequence: binary.BigEndian.Uint64(value[8:16]),
		AppliedIndex: binary.BigEndian.Uint64(value[16:]),
	}, nil
}

func WriteAuditFieldState(batch *dal.WriteSession, field byte, state AuditFieldState) error {
	var value [24]byte
	binary.BigEndian.PutUint64(value[:8], state.CreatedAt)
	binary.BigEndian.PutUint64(value[8:16], state.Sequence)
	binary.BigEndian.PutUint64(value[16:], state.AppliedIndex)

	return batch.SetBytes(auditFieldStateKey(field), value[:])
}

// ResetAuditField drops one field's old rows and identity in the same batch.
func ResetAuditField(batch *dal.WriteSession, field byte, createdAt uint64) error {
	prefix := append(AuditIndexPrefix(), field)
	if err := batch.DeleteRange(prefix, prefixUpperBound(prefix), nil); err != nil {
		return fmt.Errorf("dropping audit field %d rows: %w", field, err)
	}

	return WriteAuditFieldState(batch, field, AuditFieldState{CreatedAt: createdAt})
}
