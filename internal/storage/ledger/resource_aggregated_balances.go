package ledger

import (
	"errors"

	"github.com/uptrace/bun"

	ledger "github.com/formancehq/ledger/internal"
	"github.com/formancehq/ledger/internal/queries"
	"github.com/formancehq/ledger/internal/storage/common"
	"github.com/formancehq/ledger/pkg/features"
)

type aggregatedBalancesResourceRepositoryHandler struct {
	store *Store
}

func (h aggregatedBalancesResourceRepositoryHandler) Schema() queries.EntitySchema {
	return queries.AggregatedBalanceSchema
}

func (h aggregatedBalancesResourceRepositoryHandler) BuildDataset(query common.RepositoryHandlerBuildContext[ledger.GetAggregatedVolumesOptions]) (*bun.SelectQuery, error) {

	allAddresses, needAddressSegments := collectAddressFilters(query)
	canPushLateral := canPushAddressFilterToLateral(query.Builder)

	if query.UsePIT() {
		ret := h.store.newScopedSelect().
			ModelTableExpr(h.store.GetPrefixedRelationName("moves")).
			DistinctOn("accounts_address, asset").
			Column("accounts_address", "asset")
		if query.Opts.UseInsertionDate {
			if !h.store.ledger.HasFeature(features.FeatureMovesHistory, "ON") {
				return nil, NewErrMissingFeature(features.FeatureMovesHistory)
			}

			ret = ret.
				ColumnExpr("first_value(post_commit_volumes) over (partition by (accounts_address, asset) order by seq desc) as volumes").
				Where("insertion_date <= ?", query.PIT)
		} else {
			if !h.store.ledger.HasFeature(features.FeatureMovesHistoryPostCommitEffectiveVolumes, "SYNC") {
				return nil, NewErrMissingFeature(features.FeatureMovesHistoryPostCommitEffectiveVolumes)
			}

			ret = ret.
				ColumnExpr("first_value(post_commit_effective_volumes) over (partition by (accounts_address, asset) order by effective_date desc, seq desc) as volumes").
				Where("effective_date <= ?", query.PIT)
		}

		if needAddressSegments {
			subQuery := h.store.newScopedSelect().
				TableExpr(h.store.GetPrefixedRelationName("accounts")).
				Column("address_array").
				Where("accounts.address = accounts_address")

			subQuery = applyLateralAddressFilter(subQuery, allAddresses, canPushLateral)

			ret = ret.
				ColumnExpr("accounts.address_array as accounts_address_array").
				Join(`join lateral (?) accounts on true`, subQuery)
		}

		if query.UseFilter("metadata") {
			if h.store.ledger.HasFeature(features.FeatureAccountMetadataHistory, "SYNC") {
				subQuery := h.store.newScopedSelect().
					DistinctOn("accounts_address").
					ModelTableExpr(h.store.GetPrefixedRelationName("accounts_metadata")).
					ColumnExpr("first_value(metadata) over (partition by accounts_address order by revision desc) as metadata").
					Where("accounts_metadata.accounts_address = moves.accounts_address").
					Where("date <= ?", query.PIT)

				ret = ret.
					Join(`left join lateral (?) accounts_metadata on true`, subQuery).
					ColumnExpr(metadataOrEmpty)
			} else {
				subQuery := h.store.newScopedSelect().
					TableExpr(h.store.GetPrefixedRelationName("accounts")).
					ColumnExpr("metadata").
					Where("accounts.address = moves.accounts_address")

				ret = ret.
					Join(`left join lateral (?) accounts_metadata on true`, subQuery).
					ColumnExpr(metadataOrEmpty)
			}
		}

		return ret, nil
	} else {
		ret := h.store.newScopedSelect().
			ModelTableExpr(h.store.GetPrefixedRelationName("accounts_volumes")).
			Column("asset", "accounts_address").
			ColumnExpr("(input, output)::" + h.store.GetPrefixedRelationName("volumes") + " as volumes")

		if query.UseFilter("metadata") || needAddressSegments {
			subQuery := h.store.newScopedSelect().
				TableExpr(h.store.GetPrefixedRelationName("accounts")).
				Column("address").
				Where("accounts.address = accounts_address")

			if query.UseFilter("address") {
				subQuery = subQuery.ColumnExpr("address_array as accounts_address_array")
				ret = ret.Column("accounts_address_array")
				subQuery = applyLateralAddressFilter(subQuery, allAddresses, canPushLateral)
			}
			if query.UseFilter("metadata") {
				subQuery = subQuery.ColumnExpr("metadata")
				ret = ret.Column("metadata")
			}

			ret = ret.
				Join(`join lateral (?) accounts on true`, subQuery)
		}

		return ret, nil
	}
}

func (h aggregatedBalancesResourceRepositoryHandler) ResolveFilter(_ common.ResourceQuery[ledger.GetAggregatedVolumesOptions], operator, property string, value any) (string, []any, error) {
	switch {
	case property == "address":
		switch operator {
		case queries.OperatorIn:
			addresses, err := assetAddressArray(value)
			if err != nil {
				return "", nil, err
			}

			return "accounts_address IN (?)", []any{bun.In(addresses)}, nil
		default:
			where, args := filterAccountAddress(value.(string), "accounts_address")
			return where, args, nil
		}
	case common.MetadataRegex.Match([]byte(property)) || property == "metadata":
		if property == "metadata" {
			return "metadata -> ? is not null", []any{value}, nil
		} else {
			match := common.MetadataRegex.FindAllStringSubmatch(property, 3)

			return "metadata @> ?", []any{map[string]any{
				match[0][1]: value,
			}}, nil
		}
	default:
		return "", nil, common.NewErrInvalidQuery("unknown key '%s' when building query", property)
	}
}

func (h aggregatedBalancesResourceRepositoryHandler) Expand(_ common.ResourceQuery[ledger.GetAggregatedVolumesOptions], property string) (*bun.SelectQuery, *common.JoinCondition, error) {
	return nil, nil, errors.New("no expand available for aggregated balances")
}

func (h aggregatedBalancesResourceRepositoryHandler) Project(
	_ common.ResourceQuery[ledger.GetAggregatedVolumesOptions],
	selectQuery *bun.SelectQuery,
) (*bun.SelectQuery, error) {
	sumVolumesForAsset := h.store.db.NewSelect().
		TableExpr("(?) values", selectQuery).
		Group("asset").
		Column("asset").
		ColumnExpr("json_build_object('input', sum(((volumes).inputs)::numeric), 'output', sum(((volumes).outputs)::numeric)) as volumes")

	return h.store.db.NewSelect().
		TableExpr("(?) values", sumVolumesForAsset).
		ColumnExpr("public.aggregate_objects(json_build_object(asset, volumes)::jsonb) as aggregated"), nil
}

var _ common.RepositoryHandler[ledger.GetAggregatedVolumesOptions] = aggregatedBalancesResourceRepositoryHandler{}
