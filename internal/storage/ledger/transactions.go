package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"

	"github.com/uptrace/bun"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/formancehq/go-libs/v5/pkg/storage/bun/paginate"
	"github.com/formancehq/go-libs/v5/pkg/storage/postgres"
	. "github.com/formancehq/go-libs/v5/pkg/types/collections"
	"github.com/formancehq/go-libs/v5/pkg/types/metadata"
	"github.com/formancehq/go-libs/v5/pkg/types/pointer"
	"github.com/formancehq/go-libs/v5/pkg/types/time"

	ledger "github.com/formancehq/ledger/internal"
	"github.com/formancehq/ledger/internal/tracing"
	"github.com/formancehq/ledger/pkg/features"
)

func (store *Store) CommitTransaction(ctx context.Context, tx *ledger.Transaction) error {

	postCommitVolumes, err := store.UpdateVolumes(ctx, tx.VolumeUpdates()...)
	if err != nil {
		return fmt.Errorf("failed to update balances: %w", err)
	}
	tx.PostCommitVolumes = postCommitVolumes.Copy()

	err = store.InsertTransaction(ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to insert transaction: %w", err)
	}

	if store.ledger.HasFeature(features.FeatureMovesHistory, "ON") {
		moves := ledger.Moves{}
		postings := make([]ledger.Posting, len(tx.Postings))
		copy(postings, tx.Postings)
		slices.Reverse(postings)

		for _, posting := range postings {
			moves = append(moves, &ledger.Move{
				Account:           posting.Destination,
				Amount:            (*paginate.BigInt)(posting.Amount),
				Asset:             posting.Asset,
				InsertionDate:     tx.InsertedAt,
				EffectiveDate:     tx.Timestamp,
				PostCommitVolumes: pointer.For(postCommitVolumes[posting.Destination][posting.Asset].Copy()),
				TransactionID:     *tx.ID,
			})
			postCommitVolumes.AddInput(posting.Destination, posting.Asset, new(big.Int).Neg(posting.Amount))

			moves = append(moves, &ledger.Move{
				IsSource:          true,
				Account:           posting.Source,
				Amount:            (*paginate.BigInt)(posting.Amount),
				Asset:             posting.Asset,
				InsertionDate:     tx.InsertedAt,
				EffectiveDate:     tx.Timestamp,
				PostCommitVolumes: pointer.For(postCommitVolumes[posting.Source][posting.Asset].Copy()),
				TransactionID:     *tx.ID,
			})
			postCommitVolumes.AddOutput(posting.Source, posting.Asset, new(big.Int).Neg(posting.Amount))
		}

		slices.Reverse(moves)

		if err := store.InsertMoves(ctx, moves...); err != nil {
			return fmt.Errorf("failed to insert moves: %w", err)
		}

		if store.ledger.HasFeature(features.FeatureMovesHistoryPostCommitEffectiveVolumes, "SYNC") {
			tx.PostCommitEffectiveVolumes = moves.ComputePostCommitEffectiveVolumes()
		}
	}

	return nil
}

func (store *Store) InsertTransaction(ctx context.Context, tx *ledger.Transaction) error {
	return tracing.SkipResult(tracing.TraceWithMetric(
		ctx,
		"InsertTransaction",
		store.tracer,
		store.insertTransactionHistogram,
		func(ctx context.Context) (*ledger.Transaction, error) {
			type transaction struct {
				*ledger.Transaction `bun:",extend"`
				Sources             []string         `bun:"sources,notnull"`
				Destinations        []string         `bun:"destinations,notnull"`
				SourcesArrays       []map[string]any `bun:"sources_arrays,notnull"`
				DestinationsArrays  []map[string]any `bun:"destinations_arrays,notnull"`
			}

			sources := Map(tx.Postings, ledger.Posting.GetSource)
			sourcesArrays := Map(sources, explodeAddress)
			destinations := Map(tx.Postings, ledger.Posting.GetDestination)
			destinationsArrays := Map(destinations, explodeAddress)

			query := store.db.NewInsert().
				Model(&transaction{
					Transaction:        tx,
					Sources:            sources,
					Destinations:       destinations,
					SourcesArrays:      sourcesArrays,
					DestinationsArrays: destinationsArrays,
				}).
				ModelTableExpr(store.GetPrefixedRelationName("transactions")).
				Value("ledger", "?", store.ledger.Name).
				Returning("id, timestamp, inserted_at, updated_at")

			if tx.ID == nil {
				query = query.Value("id", "nextval(?)", store.GetPrefixedRelationName(fmt.Sprintf(`"transaction_id_%d"`, store.ledger.ID)))
			}

			_, err := query.Exec(ctx)
			if err != nil {
				err = postgres.ResolveError(err)
				switch {
				case errors.Is(err, postgres.ErrConstraintsFailed{}):
					if err.(postgres.ErrConstraintsFailed).GetConstraint() == "transactions_reference" {
						return nil, NewErrTransactionReferenceConflict(tx.Reference)
					}
					if err.(postgres.ErrConstraintsFailed).GetConstraint() == "transactions_ledger" {
						if tx.ID == nil {
							return nil, fmt.Errorf("invariant: generated transaction ID conflicts with an existing transaction: %w", err)
						}
						return nil, NewErrConcurrentTransaction(*tx.ID)
					}

					return nil, err
				default:
					return nil, err
				}
			}

			trace.SpanFromContext(ctx).SetAttributes(
				attribute.String("transaction.id", fmt.Sprint(tx.ID)),
				attribute.String("transaction.timestamp", tx.Timestamp.Format(time.RFC3339Nano)),
				attribute.String("transaction.reference", tx.Reference),
			)
			return tx, nil
		},
	))
}

// updateTxWithRetrieve try to apply to provided update query and check (if the update return no rows modified), that the row exists
func (store *Store) updateTxWithRetrieve(ctx context.Context, id uint64, query *bun.UpdateQuery) (*ledger.Transaction, bool, error) {
	type modifiedEntity struct {
		ledger.Transaction `bun:",extend"`
		Modified           bool `bun:"modified"`
	}
	me := &modifiedEntity{}

	err := store.db.NewSelect().
		With("upd", query).
		ModelTableExpr(
			"(?) transactions",
			store.db.NewSelect().
				ColumnExpr("upd.*, true as modified").
				ModelTableExpr("upd").
				UnionAll(
					store.db.NewSelect().
						ModelTableExpr(store.GetPrefixedRelationName("transactions")).
						ColumnExpr("*, false as modified").
						Where("id = ? and ledger = ?", id, store.ledger.Name).
						Limit(1),
				),
		).
		Model(me).
		ColumnExpr("*").
		Limit(1).
		Scan(ctx)

	return &me.Transaction, me.Modified, postgres.ResolveError(err)
}

func (store *Store) RevertTransaction(ctx context.Context, id uint64, at time.Time) (tx *ledger.Transaction, modified bool, err error) {
	_, err = tracing.TraceWithMetric(
		ctx,
		"RevertTransaction",
		store.tracer,
		store.revertTransactionHistogram,
		func(ctx context.Context) (*ledger.Transaction, error) {
			query := store.db.NewUpdate().
				Model(&ledger.Transaction{}).
				ModelTableExpr(store.GetPrefixedRelationName("transactions")).
				Where("id = ?", id).
				Where("reverted_at is null").
				Where("ledger = ?", store.ledger.Name).
				Returning("*")
			if at.IsZero() {
				query = query.
					Set("reverted_at = " + store.GetPrefixedRelationName("transaction_date") + "()").
					Set("updated_at = " + store.GetPrefixedRelationName("transaction_date") + "()")
			} else {
				query = query.
					Set("reverted_at = ?", at).
					Set("updated_at = ?", at)
			}

			tx, modified, err = store.updateTxWithRetrieve(ctx, id, query)
			return nil, err
		},
	)
	return tx, modified, err
}

func (store *Store) UpdateTransactionMetadata(ctx context.Context, id uint64, m metadata.Metadata, at time.Time) (tx *ledger.Transaction, modified bool, err error) {
	_, err = tracing.TraceWithMetric(
		ctx,
		"UpdateTransactionMetadata",
		store.tracer,
		store.updateTransactionMetadataHistogram,
		func(ctx context.Context) (*ledger.Transaction, error) {

			updateQuery := store.db.NewUpdate().
				Model(&ledger.Transaction{}).
				ModelTableExpr(store.GetPrefixedRelationName("transactions")).
				Where("id = ?", id).
				Where("ledger = ?", store.ledger.Name).
				Set("metadata = metadata || ?", m).
				Where("not (metadata @> ?)", m).
				Returning("*")
			if at.IsZero() {
				updateQuery = updateQuery.Set("updated_at = " + store.GetPrefixedRelationName("transaction_date") + "()")
			} else {
				updateQuery = updateQuery.Set("updated_at = ?", at)
			}

			tx, modified, err = store.updateTxWithRetrieve(ctx, id, updateQuery)

			return nil, postgres.ResolveError(err)
		},
	)
	return tx, modified, err
}

func (store *Store) DeleteTransactionMetadata(ctx context.Context, id uint64, key string, at time.Time) (tx *ledger.Transaction, modified bool, err error) {
	_, err = tracing.TraceWithMetric(
		ctx,
		"DeleteTransactionMetadata",
		store.tracer,
		store.deleteTransactionMetadataHistogram,
		func(ctx context.Context) (*ledger.Transaction, error) {
			updateQuery := store.db.NewUpdate().
				Model(&ledger.Transaction{}).
				ModelTableExpr(store.GetPrefixedRelationName("transactions")).
				Set("metadata = metadata - ?", key).
				Where("id = ?", id).
				Where("ledger = ?", store.ledger.Name).
				Where("metadata -> ? is not null", key).
				Returning("*")
			if at.IsZero() {
				updateQuery = updateQuery.Set("updated_at = " + store.GetPrefixedRelationName("transaction_date") + "()")
			} else {
				updateQuery = updateQuery.Set("updated_at = ?", at)
			}

			tx, modified, err = store.updateTxWithRetrieve(ctx, id, updateQuery)
			return nil, postgres.ResolveError(err)
		},
	)
	return tx, modified, err
}

// filterAccountAddressOnTransactions builds the predicate matching an account
// address filter value against the transaction sources and/or destinations.
//
// The returned SQL text is entirely code-authored (`<column> @> ?`); the JSON
// document built from the user-controlled address is returned in args and bound
// by the query builder, so its content can never reach the SQL text.
func filterAccountAddressOnTransactions(address string, source, destination bool) (string, []any) {
	src := strings.Split(address, ":")

	if isPartialAddress(address) {
		m := map[string]any{}
		parts := make([]string, 0)

		for i, segment := range src {
			if len(segment) == 0 {
				continue
			}
			if i == len(src)-1 && segment == "..." {
				break
			}
			m[fmt.Sprint(i)] = segment
		}
		if src[len(src)-1] != "..." {
			m[fmt.Sprint(len(src))] = nil
		}

		data, err := json.Marshal([]any{m})
		if err != nil {
			panic(err)
		}

		args := make([]any, 0, 2)
		if source {
			parts = append(parts, "sources_arrays @> ?")
			args = append(args, string(data))
		}
		if destination {
			parts = append(parts, "destinations_arrays @> ?")
			args = append(args, string(data))
		}
		return strings.Join(parts, " or "), args
	}

	data, err := json.Marshal([]string{address})
	if err != nil {
		panic(err)
	}

	parts := make([]string, 0)
	args := make([]any, 0, 2)
	if source {
		parts = append(parts, "sources @> ?")
		args = append(args, string(data))
	}
	if destination {
		parts = append(parts, "destinations @> ?")
		args = append(args, string(data))
	}
	return strings.Join(parts, " or "), args
}

func assetAddressArray(v any) ([]string, error) {
	value := v.([]any)
	addresses := Map(value, func(v any) string {
		return v.(string)
	})
	for _, address := range addresses {
		if isPartialAddress(address) {
			return nil, NewErrInvalidQuery("IN operator only supports full addresses")
		}
	}

	return addresses, nil
}

func stringArrayToPostgresArray(values []string) (string, []any) {
	placeholder := strings.TrimRight(strings.Repeat("?,", len(values)), ",")

	return "array[" + placeholder + "]", Map(values, ToAny)
}
