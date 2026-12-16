package query

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	"github.com/cockroachdb/pebble/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/proposalpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ReadLastAppliedProposalSequence returns the most recent successful proposal
// sequence, or zero when there is none.
func ReadLastAppliedProposalSequence(reader dal.PebbleReader) (uint64, error) {
	entry, err := ReadLastAppliedProposal(reader)
	if err != nil {
		return 0, err
	}

	return entry.GetSequence(), nil
}

// ReadLastAppliedProposal returns the most recent successful proposal's view.
func ReadLastAppliedProposal(reader dal.PebbleReader) (*proposalpb.AppliedProposal, error) {
	c, err := openAppliedProposalCursor(reader, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = c.Close() }()
	if !c.iter.Last() {
		return nil, c.iter.Error()
	}

	return c.value()
}

// ReadAppliedProposals scans successful audits through their compact index.
func ReadAppliedProposals(ctx context.Context, reader dal.PebbleReader, afterSequence *uint64) (cursor.Cursor[*proposalpb.AppliedProposal], error) {
	_, span := queryTracer.Start(ctx, "query.list_applied_proposals")
	defer span.End()

	return openAppliedProposalCursor(reader, afterSequence)
}

func openAppliedProposalCursor(reader dal.PebbleReader, afterSequence *uint64) (*appliedProposalCursor, error) {
	kb := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAppliedProposal)
	upper := dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryAppliedProposal)
	if afterSequence != nil && *afterSequence != math.MaxUint64 {
		kb.PutUint64(*afterSequence + 1)
	}
	lower := kb.Build()
	if afterSequence != nil && *afterSequence == math.MaxUint64 {
		lower = upper
	}
	iter, err := dal.NewBoundedIter(reader, lower, upper)
	if err != nil {
		return nil, fmt.Errorf("creating iterator for applied proposals: %w", err)
	}

	return &appliedProposalCursor{iter: iter, reader: reader}, nil
}

type appliedProposalCursor struct {
	iter    *pebble.Iterator
	reader  dal.PebbleReader
	started bool
}

func (c *appliedProposalCursor) Next() (*proposalpb.AppliedProposal, error) {
	move := c.iter.Next
	if !c.started {
		move = c.iter.First
		c.started = true
	}
	if !move() {
		if err := c.iter.Error(); err != nil {
			return nil, err
		}

		return nil, io.EOF
	}

	return c.value()
}

func (c *appliedProposalCursor) value() (*proposalpb.AppliedProposal, error) {
	key := c.iter.Key()
	if len(key) != 10 {
		return nil, fmt.Errorf("malformed applied proposal key of %d bytes", len(key))
	}
	value, err := c.iter.ValueAndErr()
	if err != nil {
		return nil, err
	}

	return decodeAppliedProposal(c.reader, binary.BigEndian.Uint64(key[2:]), value)
}

func (c *appliedProposalCursor) Close() error {
	return c.iter.Close()
}

// ReadAppliedProposal retrieves the view for a successful audit entry.
// Failed proposals have no index entry and return domain.ErrNotFound.
func ReadAppliedProposal(ctx context.Context, reader dal.PebbleGetter, sequence uint64) (*proposalpb.AppliedProposal, error) {
	_, span := queryTracer.Start(ctx, "query.get_applied_proposal",
		trace.WithAttributes(attribute.Int64("sequence", int64(sequence)))) // #nosec G115 -- The signed conversion is for the trace attribute only.
	defer span.End()

	key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAppliedProposal).PutUint64(sequence).Build()
	value, err := dal.GetValue(reader, key)
	if err != nil {
		return nil, fmt.Errorf("reading applied proposal %d: %w", sequence, err)
	}
	if value == nil {
		return nil, domain.ErrNotFound
	}

	return decodeAppliedProposal(reader, sequence, value)
}

func decodeAppliedProposal(reader dal.PebbleGetter, sequence uint64, value []byte) (*proposalpb.AppliedProposal, error) {
	if len(value) == 0 || value[0] != dal.HistoryReferenceTag {
		view := &proposalpb.AppliedProposal{}
		if err := view.UnmarshalVT(value); err != nil {
			return nil, fmt.Errorf("decoding inline applied proposal %d: %w", sequence, err)
		}

		return view, nil
	}
	if len(value) != 1 {
		return nil, fmt.Errorf("invalid applied proposal reference at sequence %d", sequence)
	}
	header, effects, err := readAuditReference(reader, sequence)
	if err != nil {
		return nil, err
	}
	if header.GetSuccess().GetMaxLogSequence() != 0 && len(effects) == 0 {
		return nil, fmt.Errorf("audit record %d is missing committed effects", sequence)
	}
	var volumes auditpb.AuditEffects
	if err := visitAuditMessage(effects, func(field protowire.Number, _, encoded []byte) error {
		if field == 2 { // AuditEffects.transient_volumes
			return volumes.UnmarshalVT(encoded)
		}

		return nil
	}); err != nil {
		return nil, fmt.Errorf("decoding transient volumes for audit %d: %w", sequence, err)
	}

	return &proposalpb.AppliedProposal{
		Sequence:         sequence,
		MinLogSequence:   header.GetSuccess().GetMinLogSequence(),
		MaxLogSequence:   header.GetSuccess().GetMaxLogSequence(),
		TransientVolumes: volumes.GetTransientVolumes(),
	}, nil
}
