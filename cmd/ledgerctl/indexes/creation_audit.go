package indexes

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// filterIndexesByCreationKey uses the idempotency-key index on the audit
// projection to find creation records whose key shares the operator prefix,
// then applies attributedIndex to confirm each entry really matches the tracked
// registry row. The index eliminates the full audit scan; a prefix operand is
// safe because each attempt appends a unique suffix after the UID segment.
func filterIndexesByCreationKey(ctx context.Context, client servicepb.BucketServiceClient, ledger, prefix, initialPrefix string, entries []*commonpb.Index) ([]*commonpb.Index, error) {
	if len(entries) == 0 {
		return []*commonpb.Index{}, nil
	}

	current := make(map[string]*commonpb.Index, len(entries))
	for _, entry := range entries {
		current[indexes.Canonical(entry.GetId())] = entry
	}

	matched := make(map[string]bool)
	cursor := ""
	seen := make(map[string]bool)

	// Both ownership paths use the same optional field. Availability errors
	// propagate; never substitute a primary scan or a partial ownership set.
	prefixFilter := func(key string) *commonpb.QueryFilter {
		return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
			Field:     commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY,
			Condition: &commonpb.AuditCondition_StringPrefix{StringPrefix: key},
		}}}
	}
	filter := prefixFilter(prefix)
	if prefix == "" {
		filter = prefixFilter(initialPrefix)
	} else if initialPrefix != "" {
		filter = &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{
			Filters: []*commonpb.QueryFilter{filter, prefixFilter(initialPrefix)},
		}}}
	}

	for {
		stream, err := client.ListAuditEntries(ctx, &servicepb.ListAuditEntriesRequest{
			Options: &commonpb.ListOptions{
				Cursor:   cursor,
				PageSize: 1000,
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
		for _, header := range page {
			if err := validateCreationHeader(header, prefix, initialPrefix); err != nil {
				return nil, err
			}
			if header.GetFailure() != nil {
				continue
			}
			// Check the listed count against the detail before deciding whether
			// the batch is a singleton, an initial batch or an unrelated shape.
			full, err := client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{Sequence: header.GetSequence()})
			if err != nil {
				return nil, fmt.Errorf("reading creation audit %d: %w", header.GetSequence(), err)
			}
			if full.GetSequence() != header.GetSequence() ||
				full.GetOrderCount() != header.GetOrderCount() ||
				full.GetIdempotency().GetKey() != header.GetIdempotency().GetKey() ||
				!slices.Equal(full.GetLedgers(), header.GetLedgers()) ||
				!proto.Equal(full.GetTimestamp(), header.GetTimestamp()) ||
				!proto.Equal(full.GetSuccess(), header.GetSuccess()) {
				return nil, fmt.Errorf("creation audit %d detail disagrees with its listed header", header.GetSequence())
			}
			canonical, err := attributedIndex(full, ledger, prefix, current)
			if err != nil {
				return nil, err
			}
			if canonical != "" {
				matched[canonical] = true
			}
			initialIndexes, err := attributedInitialIndexes(full, ledger, initialPrefix, current)
			if err != nil {
				return nil, err
			}
			for canonical := range initialIndexes {
				matched[canonical] = true
			}
		}
		next := cmdutil.NextCursorFromTrailer(stream.Trailer())
		if next == "" {
			break
		}
		if seen[next] {
			return nil, errors.New("creation audit pagination repeated cursor")
		}
		seen[next] = true
		cursor = next
	}

	result := make([]*commonpb.Index, 0, len(matched))
	for _, entry := range entries {
		if matched[indexes.Canonical(entry.GetId())] {
			result = append(result, entry)
		}
	}

	return result, nil
}

// A returned row must satisfy the prefix filter. Missing data cannot serve
// as negative ownership evidence. Explicit failures can be skipped without
// a body fetch, including rejections before any order was executed.
func validateCreationHeader(entry *auditpb.AuditEntry, prefix, initialPrefix string) error {
	seq := entry.GetSequence()
	if seq == 0 {
		return errors.New("creation audit header is missing its sequence")
	}
	key := entry.GetIdempotency().GetKey()
	if key == "" {
		return fmt.Errorf("creation audit %d header is missing its idempotency key", seq)
	}
	if (prefix == "" || !strings.HasPrefix(key, prefix)) && (initialPrefix == "" || !strings.HasPrefix(key, initialPrefix)) {
		return fmt.Errorf("creation audit %d header does not match the requested key prefixes", seq)
	}
	if entry.GetFailure() != nil {
		return nil
	}
	if entry.GetSuccess() == nil {
		return fmt.Errorf("creation audit %d header is missing its outcome", seq)
	}
	if entry.GetOrderCount() == 0 || entry.GetTimestamp().GetData() == 0 {
		return fmt.Errorf("creation audit %d header is missing order count or timestamp", seq)
	}

	return nil
}

func attributedIndex(entry *auditpb.AuditEntry, ledger, prefix string, current map[string]*commonpb.Index) (string, error) {
	success := entry.GetSuccess()
	if prefix == "" || !strings.HasPrefix(entry.GetIdempotency().GetKey(), prefix) || success == nil {
		return "", nil
	}
	orders, err := readCreationOrders(entry)
	if err != nil {
		return "", err
	}
	if len(orders) != 1 {
		return "", nil
	}

	scoped := orders[0].GetLedgerScoped()
	create := scoped.GetApply().GetCreateIndex()
	if scoped.GetLedger() != ledger || create == nil {
		return "", nil
	}
	fresh, err := freshCreationLogs(entry)
	if err != nil || !fresh {
		return "", err
	}
	canonical := indexes.Canonical(create.GetId())
	matches, err := matchesCreationDate(entry, current[canonical])
	if err != nil || !matches {
		return "", err
	}

	return canonical, nil
}
