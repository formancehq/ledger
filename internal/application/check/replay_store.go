package check

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"os"

	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/application/check/scratch"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Key prefixes for the replay store.
const (
	replayPrefixVolume      = 'V'
	replayPrefixMetadata    = 'M'
	replayPrefixTransaction = 'T'
	replayPrefixReference   = 'R'
)

// Metadata value encoding in the replay store:
// key: [replayPrefixMetadata][canonicalKey]
// value: [flag][optional marshaled MetadataValue]
const (
	metaFlagSet     = 0x00
	metaFlagDeleted = 0x01
)

// replayStore rebuilds the projections in a disposable ordered file.
type replayStore struct {
	noAccountTypesLedger string
	noAccountTypesKnown  bool
	ledgerLifeCache      ledgerLifeCache
	db                   *scratch.Tree
	points               *pointIndex
	ctx                  context.Context
	tempDir              string
}

func newReplayStore(ctx context.Context) (*replayStore, error) {
	dir, err := os.MkdirTemp("", "checker-replay-*")
	if err != nil {
		return nil, fmt.Errorf("creating temp dir: %w", err)
	}

	db, err := scratch.Open(ctx, dir)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("opening projection scratch index: %w", err), os.RemoveAll(dir))
	}

	return &replayStore{db: db, ctx: ctx, tempDir: dir}, nil
}

func (s *replayStore) Close() error {
	var pointErr error
	if s.points != nil {
		pointErr = s.points.Close()
	}

	return errors.Join(pointErr, s.db.Close(), os.RemoveAll(s.tempDir))
}

func (s *replayStore) putPoint(key, value []byte) error {
	if s.points == nil {
		points, err := openPointIndex(s.ctx, s.tempDir)
		if err != nil {
			return fmt.Errorf("opening audit point index: %w", err)
		}
		s.points = points
	}

	return s.points.put(key, value)
}

func (s *replayStore) getPoint(key []byte) ([]byte, bool, error) {
	if s.points == nil {
		return nil, false, nil
	}

	return s.points.get(key)
}

// replayKey builds a prefixed key: [prefix][canonicalKey].
func replayKey(prefix byte, canonicalKey []byte) []byte {
	key := make([]byte, 1+len(canonicalKey))
	key[0] = prefix
	copy(key[1:], canonicalKey)

	return key
}

// deleteLedgerData removes every replay row scoped to the ledger, mirroring
// the live apply's same-apply purge (state.DeleteLedgerData): after a
// replayed DeleteLedger the expected projections must be as empty as the
// store. Each prefix uses ledger-scoped canonical keys that start with
// the fixed-size padded name block.
func (s *replayStore) deleteLedgerData(ledgerName string) error {
	for _, prefix := range []byte{replayPrefixVolume, replayPrefixMetadata, replayPrefixTransaction, replayPrefixReference, replayPrefixNumscriptContent, replayPrefixNumscriptVersion, replayPrefixIndex, replayPrefixAccountType, replayPrefixTransactionMetadata, replayPrefixTransactionPosting} {
		if err := s.deleteLedgerRows(prefix, ledgerName); err != nil {
			return err
		}
	}

	return nil
}

func (s *replayStore) deleteLedgerRows(prefix byte, ledger string) error {
	var pad [dal.LedgerNameFixedSize]byte
	copy(pad[:], ledger)
	start := replayKey(prefix, pad[:])

	if err := s.db.DeleteRange(start, dal.PrefixUpperBound(start)); err != nil {
		return fmt.Errorf("deleting replay rows (prefix=%c) for ledger %q: %w", prefix, ledger, err)
	}

	return nil
}

func decodeReplayVolumePair(val []byte) (*raftcmdpb.VolumePair, error) {
	if len(val) != 64 {
		return nil, fmt.Errorf("invalid replay volume length: %d", len(val))
	}
	var in, out uint256.Int
	in.SetBytes32(val[:32])
	out.SetBytes32(val[32:64])

	return &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256(&in),
		Output: commonpb.NewUint256(&out),
	}, nil
}

func encodeReplayVolumePair(in, out *uint256.Int) [64]byte {
	var buf [64]byte
	in.PutUint256(buf[:32])
	out.PutUint256(buf[32:64])

	return buf
}

// AddVolumeDelta rewrites one cumulative pair. Wraparound uses the same
// uint256 addition as the old merge operator and live volume representation.
func (s *replayStore) AddVolumeDelta(canonicalKey []byte, inputDelta, outputDelta *big.Int) error {
	key := replayKey(replayPrefixVolume, canonicalKey)
	in, out, _, err := s.readReplayVolumeU256(key)
	if err != nil {
		return err
	}
	var input, output uint256.Int
	input.SetFromBig(inputDelta)
	output.SetFromBig(outputDelta)
	in.Add(&in, &input)
	out.Add(&out, &output)
	buf := encodeReplayVolumePair(&in, &out)

	return s.db.Set(key, buf[:])
}

// GetVolume reads the current accumulated pair, or nil if it does not exist.
func (s *replayStore) GetVolume(canonicalKey []byte) (*raftcmdpb.VolumePair, error) {
	in, out, found, err := s.getPostCommitVolumeU256(canonicalKey)
	if err != nil || !found {
		return nil, err
	}

	return &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256(&in),
		Output: commonpb.NewUint256(&out),
	}, nil
}

func (s *replayStore) getPostCommitVolumeU256(canonicalKey []byte) (in, out uint256.Int, found bool, err error) {
	return s.readReplayVolumeU256(replayKey(replayPrefixVolume, canonicalKey))
}

func (s *replayStore) readReplayVolumeU256(key []byte) (in, out uint256.Int, found bool, err error) {
	var buf [64]byte
	val, found, err := s.db.GetInto(key, buf[:0])
	if err != nil {
		return in, out, false, fmt.Errorf("reading replay volume: %w", err)
	}
	if !found {
		return in, out, false, nil
	}
	if len(val) != len(buf) {
		return in, out, false, fmt.Errorf("unmarshaling replay volume: invalid length %d", len(val))
	}
	in.SetBytes32(val[:32])
	out.SetBytes32(val[32:])

	return in, out, true, nil
}

// deleteVolume removes a volume entry from the replay store.
func (s *replayStore) DeleteVolume(canonicalKey []byte) error {
	key := replayKey(replayPrefixVolume, canonicalKey)

	return s.db.Delete(key)
}

// moveVolume transfers accumulated volume from oldKey to newKey:
// newVolume += oldVolume, then deletes oldKey.
// If oldKey has no volume, this is a no-op.
func (s *replayStore) MoveVolume(oldCanonicalKey, newCanonicalKey []byte) error {
	oldVol, err := s.GetVolume(oldCanonicalKey)
	if err != nil {
		return err
	}
	if oldVol == nil {
		return nil // nothing to move
	}

	// Add old volume to new key
	inBig := oldVol.GetInput().ToBigInt()
	outBig := oldVol.GetOutput().ToBigInt()

	if err := s.AddVolumeDelta(newCanonicalKey, inBig, outBig); err != nil {
		return err
	}

	return s.DeleteVolume(oldCanonicalKey)
}

// moveMetadata transfers a metadata entry from oldKey to newKey.
// If oldKey has no metadata, this is a no-op.
func (s *replayStore) MoveMetadata(oldCanonicalKey, newCanonicalKey []byte) error {
	oldKey := replayKey(replayPrefixMetadata, oldCanonicalKey)

	val, found, err := s.db.Get(oldKey)
	if err != nil {
		return fmt.Errorf("reading metadata for move: %w", err)
	}
	if !found {
		return nil
	}

	newKey := replayKey(replayPrefixMetadata, newCanonicalKey)
	if err := s.db.Set(newKey, val); err != nil {
		return err
	}

	return s.db.Delete(oldKey)
}

// setMetadata stores a metadata value in the replay store (pure write). The
// typed value is kept intact — a marshaled MetadataValue after the flag byte —
// so the compare pass can flag a live row whose type diverges from the log
// (e.g. a bool stored as its string rendering).
func (s *replayStore) SetMetadata(canonicalKey []byte, value *commonpb.MetadataValue) error {
	key := replayKey(replayPrefixMetadata, canonicalKey)

	encoded, err := value.MarshalVT()
	if err != nil {
		return fmt.Errorf("marshaling metadata value: %w", err)
	}

	data := make([]byte, 1+len(encoded))
	data[0] = metaFlagSet
	copy(data[1:], encoded)

	return s.db.Set(key, data)
}

// deleteMetadata marks a metadata key as deleted in the replay store (pure write).
func (s *replayStore) DeleteMetadata(canonicalKey []byte) error {
	key := replayKey(replayPrefixMetadata, canonicalKey)

	return s.db.Set(key, []byte{metaFlagDeleted})
}

// SetTransactionReference records an expected reference→txID assignment.
// References are set-once (admission rejects duplicates), so a plain Set is
// the whole merge; compareReferences reads these back against the stored
// SubAttrReference index.
func (s *replayStore) SetTransactionReference(ledgerName, reference string, txID uint64) error {
	key := replayKey(replayPrefixReference, domain.TransactionReferenceKey{LedgerName: ledgerName, Reference: reference}.Bytes())

	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], txID)

	return s.db.Set(key, buf[:])
}

// SetDefaultEnforcementMode is a no-op here because the enforcement mode lives
// on LedgerInfo, not in the attribute merge store. Checker.Check folds the
// update into its expectedEnforcementModes map and compares it separately.
func (s *replayStore) SetDefaultEnforcementMode(_ string, _ commonpb.ChartEnforcementMode) error {
	return nil
}

// SetMetadataFieldType / RemoveMetadataFieldType are no-ops here: the schema
// lives on LedgerInfo, not in this attribute merge store. The checker re-derives
// the expected schema in the Check() replay loop (as it does for index activity)
// and verifies it against the stored LedgerInfo in compareSchema.
func (s *replayStore) SetMetadataFieldType(string, commonpb.TargetType, string, commonpb.MetadataType) error {
	return nil
}

func (s *replayStore) RemoveMetadataFieldType(string, commonpb.TargetType, string) error {
	return nil
}

// CreateIndex / DropIndex are no-ops here: the checker folds the index
// registry itself (observeIndex in the Check() replay loop) and verifies
// it against the stored rows in compareIndexes.
func (s *replayStore) CreateIndex(string, *commonpb.IndexID, *commonpb.Timestamp) error {
	return nil
}

func (s *replayStore) DropIndex(string, *commonpb.IndexID) error {
	return nil
}

// newPrefixIter scopes reads to a single projection prefix.
func (s *replayStore) newPrefixIter(prefix byte) *scratch.Iterator {
	return s.db.Iter([]byte{prefix}, []byte{prefix + 1})
}
