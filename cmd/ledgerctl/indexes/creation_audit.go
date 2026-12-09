package indexes

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// filterIndexesByCreationKey uses the audit timestamp index to find the
// proposal that created each current registry row. The key prefix and complete
// creation batch must then prove ownership. This avoids
// materializing an arbitrarily large set of later attempts under the prefix.
func filterIndexesByCreationKey(ctx context.Context, client servicepb.BucketServiceClient, ledger, prefix, initialPrefix string, entries []*commonpb.Index) ([]*commonpb.Index, error) {
	if len(entries) == 0 {
		return []*commonpb.Index{}, nil
	}

	current := make(map[string]*commonpb.Index, len(entries))
	for _, entry := range entries {
		current[indexes.Canonical(entry.GetId())] = entry
	}

	matched := make(map[string]bool)
	seenDates := make(map[uint64]bool)
	for _, index := range entries {
		if index.GetCreatedAt() == nil {
			continue
		}
		date := index.GetCreatedAt().GetData()
		if seenDates[date] {
			continue
		}
		seenDates[date] = true
		// A proposal's effective timestamp strictly advances. Querying the
		// indexed creation timestamp bounds work to that proposal regardless of
		// how many later attempts share the operator's key prefix.
		filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
			Field:     commonpb.AuditField_AUDIT_FIELD_TIMESTAMP,
			Condition: &commonpb.AuditCondition_UintCond{UintCond: &commonpb.UintCondition{Min: &date, Max: &date}},
		}}}
		stream, err := client.ListAuditEntries(ctx, &servicepb.ListAuditEntriesRequest{
			Options: &commonpb.ListOptions{
				PageSize: 2,
				Filter:   filter,
			},
		})
		if err != nil {
			return nil, fmt.Errorf("listing creation audit: %w", err)
		}
		page, err := cmdutil.CollectStream(stream)
		if err != nil {
			return nil, fmt.Errorf("receiving creation audit: %w", err)
		}
		if len(page) > 1 || cmdutil.NextCursorFromTrailer(stream.Trailer()) != "" {
			return nil, errors.New("creation timestamp matched multiple audit entries")
		}
		for _, header := range page {
			// Fetch a full body only for a successful operator creation key.
			if header.GetSuccess() == nil || (prefix == "" || !strings.HasPrefix(header.GetIdempotency().GetKey(), prefix)) && (initialPrefix == "" || !strings.HasPrefix(header.GetIdempotency().GetKey(), initialPrefix)) {
				continue
			}
			full, err := client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{Sequence: header.GetSequence()})
			if err != nil {
				return nil, fmt.Errorf("reading creation audit %d: %w", header.GetSequence(), err)
			}
			if full.GetSequence() != header.GetSequence() {
				return nil, fmt.Errorf("creation audit sequence mismatch: requested %d, received %d", header.GetSequence(), full.GetSequence())
			}
			if canonical, err := attributedIndex(full, ledger, prefix, current); err != nil {
				return nil, err
			} else if canonical != "" {
				matched[canonical] = true
			}
			initial, err := attributedInitialIndexes(full, ledger, initialPrefix, current)
			if err != nil {
				return nil, err
			}
			for canonical := range initial {
				matched[canonical] = true
			}
		}
	}

	result := make([]*commonpb.Index, 0, len(matched))
	for _, entry := range entries {
		if matched[indexes.Canonical(entry.GetId())] {
			result = append(result, entry)
		}
	}

	return result, nil
}

func attributedIndex(entry *auditpb.AuditEntry, ledger, prefix string, current map[string]*commonpb.Index) (string, error) {
	success := entry.GetSuccess()
	if prefix == "" || !strings.HasPrefix(entry.GetIdempotency().GetKey(), prefix) || success == nil || entry.GetOrderCount() != 1 || len(entry.GetItems()) != 1 {
		return "", nil
	}
	item := entry.GetItems()[0]
	seq := item.GetLogSequence()
	if item.GetOrderIndex() != 0 || seq == 0 || success.GetMinLogSequence() != seq || success.GetMaxLogSequence() != seq {
		return "", nil
	}
	order := &raftcmdpb.Order{}
	if err := order.UnmarshalVT(item.GetSerializedOrder()); err != nil {
		return "", fmt.Errorf("decoding creation audit %d: %w", entry.GetSequence(), err)
	}
	scoped := order.GetLedgerScoped()
	create := scoped.GetApply().GetCreateIndex()
	if scoped.GetLedger() != ledger || create == nil || !indexes.Supported(create.GetId()) {
		return "", nil
	}
	canonical := indexes.Canonical(create.GetId())
	idx := current[canonical]
	if idx == nil || entry.GetTimestamp() == nil || idx.GetCreatedAt() == nil || entry.GetTimestamp().GetData() != idx.GetCreatedAt().GetData() {
		return "", nil
	}

	return canonical, nil
}
