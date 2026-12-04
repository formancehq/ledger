// Package logrecord encodes and reads physical history records independently
// of the logical Log protobuf.
package logrecord

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const (
	signingManifestMagic = "\x00LGR"
	signingFormatVersion = 1
	signingManifestSize  = len(signingManifestMagic) + 1 + 8
	MaxSigningFieldBlock = 16 << 10
	descendantField      = 2 // common.RevokedSigningKeyLog.cascaded_key_ids

	// SigningFragmentsStorageSchema is the first storage schema that can
	// contain split signing logs.
	SigningFragmentsStorageSchema uint32 = 4
)

// SigningCascade carries the logical log with its descendant list out of
// line. Use the physical sequence from the primary key when scanning it.
type SigningCascade struct {
	shell *commonpb.Log
	count uint64
}

func signingFragmentPrefix(sequence uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{dal.ZoneHistory, dal.SubHistoryLogFragment}, sequence)
}

func signingFragmentKey(sequence, ordinal uint64) []byte {
	return binary.BigEndian.AppendUint64(signingFragmentPrefix(sequence), ordinal)
}

// StageSigningCascade emits ordered fragments and returns the manifest to
// publish at the original log key. put must consume or copy each fragment
// before returning. The caller must commit the manifest only after every
// fragment is durable, or commit both together in the same batch.
// Non-revocation logs are not accepted.
func StageSigningCascade(sequence uint64, log *commonpb.Log, put func(key, value []byte) error) ([]byte, error) {
	revoked := log.GetPayload().GetRevokeSigningKey()
	if revoked == nil {
		return nil, errors.New("cannot split a log without a signing revocation")
	}
	header := signingLogShell(log, revoked)
	if size := header.SizeVT(); size > MaxSigningFieldBlock-signingManifestSize {
		return nil, fmt.Errorf("signing log shell is too large: %d bytes", size)
	}
	shell, err := header.MarshalVT()
	if err != nil {
		return nil, fmt.Errorf("encoding signing log shell: %w", err)
	}

	var buffer [MaxSigningFieldBlock]byte
	block := buffer[:0]
	ordinal := uint64(0)
	flush := func() error {
		if err := put(signingFragmentKey(sequence, ordinal), block); err != nil {
			return fmt.Errorf("writing signing fragment %d for log %d: %w", ordinal, sequence, err)
		}
		ordinal++
		block = buffer[:0]

		return nil
	}
	for _, id := range revoked.GetCascadedKeyIds() {
		if len(id) > MaxSigningFieldBlock {
			return nil, errors.New("signing descendant does not fit in a fragment")
		}
		width := protowire.SizeTag(descendantField) + protowire.SizeBytes(len(id))
		if width > MaxSigningFieldBlock {
			return nil, errors.New("signing descendant does not fit in a fragment")
		}
		if width > cap(block)-len(block) {
			if err := flush(); err != nil {
				return nil, err
			}
		}
		block = protowire.AppendTag(block, descendantField, protowire.BytesType)
		block = protowire.AppendString(block, id)
	}
	if len(block) != 0 {
		if err := flush(); err != nil {
			return nil, err
		}
	}

	manifest := append([]byte(signingManifestMagic), signingFormatVersion)
	manifest = binary.BigEndian.AppendUint64(manifest, uint64(len(revoked.GetCascadedKeyIds())))

	return append(manifest, shell...), nil
}

func signingLogShell(log *commonpb.Log, revoked *commonpb.RevokedSigningKeyLog) *commonpb.Log {
	// Copy only bounded fields. In particular, cloning the original log would
	// allocate another complete descendant slice. The marshal call reads the
	// original signature without modifying it.
	shell := &commonpb.Log{
		Sequence:          log.GetSequence(),
		ResponseSignature: log.GetResponseSignature(),
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_RevokeSigningKey{
			RevokeSigningKey: &commonpb.RevokedSigningKeyLog{KeyId: revoked.GetKeyId()},
		}},
	}
	shell.ProtoReflect().SetUnknown(log.ProtoReflect().GetUnknown())
	shell.GetPayload().ProtoReflect().SetUnknown(log.GetPayload().ProtoReflect().GetUnknown())
	shell.GetPayload().GetRevokeSigningKey().ProtoReflect().SetUnknown(revoked.ProtoReflect().GetUnknown())

	return shell
}

// DecodeSigningCascade reports whether value has the split format marker.
// The marker begins with an illegal protobuf tag; it cannot alias a legacy
// encoded Log. The caller is responsible for enabling this format only at
// a supported storage schema.
func DecodeSigningCascade(value []byte) (record *SigningCascade, split bool, err error) {
	if !bytes.HasPrefix(value, []byte(signingManifestMagic)) {
		return nil, false, nil
	}
	if len(value) < signingManifestSize || len(value) > MaxSigningFieldBlock {
		return nil, true, fmt.Errorf("invalid split signing log manifest size: %d", len(value))
	}
	if version := value[len(signingManifestMagic)]; version != signingFormatVersion {
		return nil, true, fmt.Errorf("unsupported split signing log version %d", version)
	}
	shell := new(commonpb.Log)
	if err := shell.UnmarshalVT(value[signingManifestSize:]); err != nil {
		return nil, true, fmt.Errorf("decoding split signing log shell: %w", err)
	}
	if revoked := shell.GetPayload().GetRevokeSigningKey(); revoked == nil || len(revoked.GetCascadedKeyIds()) != 0 {
		return nil, true, errors.New("split signing log shell must be a revocation with no descendants")
	}
	count := binary.BigEndian.Uint64(value[signingManifestSize-8 : signingManifestSize])

	return &SigningCascade{shell: shell, count: count}, true, nil
}

// Shell returns the decoded log without its descendants. It is read-only.
func (c *SigningCascade) Shell() *commonpb.Log {
	return c.shell
}

// OpenDescendants opens a stream over complete fields in physical order.
// Reader must see the same snapshot as the manifest. The physical key, not
// Shell.Sequence, authorizes which fragment namespace the cursor reads.
func (c *SigningCascade) OpenDescendants(ctx context.Context, reader dal.PebbleReader, sequence uint64) (*SigningDescendantCursor, error) {
	return c.OpenDescendantsWithScan(ctx, sequence, func(lower, upper []byte) (SigningFragmentIterator, error) {
		return dal.NewBoundedIter(reader, lower, upper)
	})
}

// SigningFragmentIterator can check the encoded size before loading a value.
type SigningFragmentIterator interface {
	dal.OrderedIterator
	LazyValue() pebble.LazyValue
}

// OpenDescendantsWithScan lets a snapshot owner renew the physical iterator
// without changing the order or validation of signing fragments.
func (c *SigningCascade) OpenDescendantsWithScan(ctx context.Context, sequence uint64, open func(lower, upper []byte) (SigningFragmentIterator, error)) (*SigningDescendantCursor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefix := signingFragmentPrefix(sequence)
	rows, err := open(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return nil, err
	}

	return &SigningDescendantCursor{ctx: ctx, rows: rows, prefixLen: len(prefix), sequence: sequence, count: c.count}, nil
}

// SigningDescendantCursor retains at most one fragment. Close it before
// closing the reader, even if iteration ends early.
type SigningDescendantCursor struct {
	ctx       context.Context
	rows      SigningFragmentIterator
	block     []byte
	sequence  uint64
	count     uint64
	seen      uint64
	ordinal   uint64
	prefixLen int
	started   bool
	done      bool
}

// Next returns an ID borrowed until the next call or until Close. Only EOF
// after the final ID proves that there are no trailing fragments.
func (c *SigningDescendantCursor) Next() ([]byte, error) {
	if c.done || c.rows == nil {
		return nil, io.EOF
	}
	if err := c.ctx.Err(); err != nil {
		c.done = true

		return nil, err
	}
	if len(c.block) == 0 {
		if err := c.advance(); err != nil {
			c.done = true

			return nil, err
		}
	}
	if c.seen == c.count {
		c.done = true

		return nil, fmt.Errorf("surplus descendants in signing log %d", c.sequence)
	}
	field, typ, n := protowire.ConsumeTag(c.block)
	if n < 0 || field != descendantField || typ != protowire.BytesType {
		c.done = true

		return nil, fmt.Errorf("invalid descendant field in fragment %d for signing log %d", c.ordinal-1, c.sequence)
	}
	id, size := protowire.ConsumeBytes(c.block[n:])
	if size < 0 {
		c.done = true

		return nil, fmt.Errorf("invalid descendant framing in fragment %d for signing log %d: %w", c.ordinal-1, c.sequence, protowire.ParseError(size))
	}
	c.seen++
	c.block = c.block[n+size:]

	return id, nil
}

func (c *SigningDescendantCursor) advance() error {
	var valid bool
	if c.started {
		valid = c.rows.Next()
	} else {
		valid = c.rows.First()
		c.started = true
	}
	if !valid {
		if err := c.rows.Error(); err != nil {
			return err
		}
		if c.seen != c.count {
			return fmt.Errorf("incomplete signing log %d: read %d of %d descendants", c.sequence, c.seen, c.count)
		}

		return io.EOF
	}
	key := c.rows.Key()
	if len(key) != c.prefixLen+8 || binary.BigEndian.Uint64(key[c.prefixLen:]) != c.ordinal {
		return fmt.Errorf("missing or malformed fragment %d for signing log %d", c.ordinal, c.sequence)
	}
	lazy := c.rows.LazyValue()
	if n := lazy.Len(); n <= 0 || n > MaxSigningFieldBlock {
		return fmt.Errorf("invalid fragment %d size %d for signing log %d", c.ordinal, n, c.sequence)
	}
	var err error
	c.block, err = c.rows.ValueAndErr()
	c.ordinal++

	return err
}

func (c *SigningDescendantCursor) Close() error {
	if c.rows == nil {
		return nil
	}
	err := c.rows.Close()
	c.rows, c.block = nil, nil

	return err
}

// VisitDescendants scans the entire list and checks for trailing fragments.
func (c *SigningCascade) VisitDescendants(ctx context.Context, reader dal.PebbleReader, sequence uint64, visit func([]byte) error) error {
	cursor, err := c.OpenDescendants(ctx, reader, sequence)
	if err != nil {
		return err
	}

	return cursor.VisitRemaining(visit)
}

// VisitRemaining consumes and closes the cursor, including on failure.
func (c *SigningDescendantCursor) VisitRemaining(visit func([]byte) error) (retErr error) {
	defer func() { retErr = errors.Join(retErr, c.Close()) }()
	for {
		id, err := c.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := visit(id); err != nil {
			return err
		}
	}
}

// Materialize reconstructs the logical protobuf for existing log clients.
// The checker should use VisitDescendants to avoid allocating the full list.
func (c *SigningCascade) Materialize(ctx context.Context, reader dal.PebbleReader, sequence uint64) (*commonpb.Log, error) {
	log := new(commonpb.Log)
	if err := c.MaterializeInto(ctx, reader, sequence, log); err != nil {
		return nil, err
	}

	return log, nil
}

// MaterializeInto reconstructs the logical protobuf in a caller-owned
// destination. It leaves the destination unchanged if any fragment fails.
func (c *SigningCascade) MaterializeInto(ctx context.Context, reader dal.PebbleReader, sequence uint64, into *commonpb.Log) error {
	log := c.shell.CloneVT()
	revoke := log.GetPayload().GetRevokeSigningKey()
	if err := c.VisitDescendants(ctx, reader, sequence, func(id []byte) error {
		revoke.CascadedKeyIds = append(revoke.CascadedKeyIds, string(id))

		return nil
	}); err != nil {
		return err
	}
	into.Reset()
	into.Sequence, into.Payload, into.ResponseSignature = log.GetSequence(), log.GetPayload(), log.GetResponseSignature()
	into.ProtoReflect().SetUnknown(log.ProtoReflect().GetUnknown())

	return nil
}
