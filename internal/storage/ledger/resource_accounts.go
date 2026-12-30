package ledger

import (
	"fmt"

	"github.com/uptrace/bun"

	"github.com/formancehq/ledger/internal/queries"
	"github.com/formancehq/ledger/internal/storage/common"
	"github.com/formancehq/ledger/pkg/features"
)

type accountsResourceHandler struct {
	store *Store
}

func (h accountsResourceHandler) Schema() queries.EntitySchema {
	return queries.AccountSchema
}

func (h accountsResourceHandler) BuildDataset(opts common.RepositoryHandlerBuildContext[any]) (*bun.SelectQuery, error) {
	ret := h.store.newScopedSelect().
		ModelTableExpr(h.store.GetPrefixedRelationName("accounts")).
		Column("address", "address_array", "first_usage", "insertion_date", "updated_at")

	if opts.PIT != nil && !opts.PIT.IsZero() {
		ret = ret.Where("accounts.first_usage <= ?", opts.PIT)
	}

	if h.store.ledger.HasFeature(features.FeatureAccountMetadataHistory, "SYNC") && opts.PIT != nil && !opts.PIT.IsZero() {
		selectDistinctAccountMetadataHistories := h.store.newScopedSelect().
			DistinctOn("accounts_address").
			ModelTableExpr(h.store.GetPrefixedRelationName("accounts_metadata")).
			Column("accounts_address").
			ColumnExpr("first_value(metadata) over (partition by accounts_address order by revision desc) as metadata").
			Where("date <= ?", opts.PIT)

		ret = ret.
			Join(
				`left join (?) accounts_metadata on accounts_metadata.accounts_address = accounts.address`,
				selectDistinctAccountMetadataHistories,
			).
			ColumnExpr(metadataOrEmpty)
	} else {
		ret = ret.ColumnExpr("accounts.metadata")
	}

	return ret, nil
}

func (h accountsResourceHandler) ResolveFilter(opts common.ResourceQuery[any], operator, property string, value any) (string, []any, error) {
	switch {
	case property == "address":
		fallthrough
	case property == "account":
		switch operator {
		case queries.OperatorIn:
			addresses, err := assetAddressArray(value)
			if err != nil {
				return "", nil, err
			}

			return "address IN (?)", []any{bun.In(addresses)}, nil
		default:
			where, args := filterAccountAddress(value.(string), "address")
			return where, args, nil
		}

	case property == "first_usage" || property == "insertion_date" || property == "updated_at":
		value, err := common.NormalizeDateFilterValue(value)
		if err != nil {
			return "", nil, err
		}
		return fmt.Sprintf("%s %s ?", property, common.ConvertOperatorToSQL(operator)), []any{value}, nil
	case balanceRegex.MatchString(property) || property == "balance":

		selectBalance := h.store.newScopedSelect().
			Where("accounts_address = dataset.address")

		if opts.PIT != nil && !opts.PIT.IsZero() {
			if !h.store.ledger.HasFeature(features.FeatureMovesHistory, "ON") {
				return "", nil, NewErrMissingFeature(features.FeatureMovesHistory)
			}
			selectBalance = selectBalance.
				ModelTableExpr(h.store.GetPrefixedRelationName("moves")).
				DistinctOn("asset").
				ColumnExpr("first_value((post_commit_effective_volumes).inputs - (post_commit_effective_volumes).outputs) over (partition by (accounts_address, asset) order by effective_date desc, seq desc) as balance").
				Where("effective_date <= ?", opts.PIT)
		} else {
			selectBalance = selectBalance.
				ModelTableExpr(h.store.GetPrefixedRelationName("accounts_volumes")).
				ColumnExpr("input - output as balance")
		}

		if balanceRegex.MatchString(property) {
			selectBalance = selectBalance.Where("asset = ?", balanceRegex.FindAllStringSubmatch(property, 2)[0][1])
		}

		// Return the sub-select as a bound argument instead of its rendered
		// text: the asset (taken from the property name) and the compared value
		// are user-controlled and must never end up in SQL text that is parsed
		// again for placeholders.
		return "(?)", []any{h.store.db.NewSelect().
			TableExpr("(?) balance", selectBalance).
			ColumnExpr(fmt.Sprintf("balance %s ?", common.ConvertOperatorToSQL(operator)), value)}, nil
	case property == "metadata":
		return "metadata -> ? is not null", []any{value}, nil

	case common.MetadataRegex.Match([]byte(property)):
		match := common.MetadataRegex.FindAllStringSubmatch(property, 3)

		return "metadata @> ?", []any{map[string]any{
			match[0][1]: value,
		}}, nil
	default:
		return "", nil, common.NewErrInvalidQuery("invalid filter property %s", property)
	}
}

func (h accountsResourceHandler) Project(_ common.ResourceQuery[any], selectQuery *bun.SelectQuery) (*bun.SelectQuery, error) {
	return selectQuery.ColumnExpr("*"), nil
}

func (h accountsResourceHandler) Expand(opts common.ResourceQuery[any], property string) (*bun.SelectQuery, *common.JoinCondition, error) {
	// The expand property is attacker-controlled (query parameter or cursor
	// payload) and used below as a SQL alias. Only allow-listed names may
	// reach the query; every other value is rejected before any SQL is built.
	// The alias is a constant per supported name, quoted structurally with
	// bun.Ident — never derived from the raw input via string transformation.
	var alias string
	switch property {
	case "volumes":
		if !h.store.ledger.HasFeature(features.FeatureMovesHistory, "ON") {
			return nil, nil, common.NewErrInvalidQuery("feature %s must be 'ON' to use volumes", features.FeatureMovesHistory)
		}
		alias = "volumes"
	case "effectiveVolumes":
		if !h.store.ledger.HasFeature(features.FeatureMovesHistoryPostCommitEffectiveVolumes, "SYNC") {
			return nil, nil, common.NewErrInvalidQuery("feature %s must be 'SYNC' to use effectiveVolumes", features.FeatureMovesHistoryPostCommitEffectiveVolumes)
		}
		alias = "effective_volumes"
	default:
		return nil, nil, common.NewErrInvalidQuery("invalid expand property %s", property)
	}

	selectRowsQuery := h.store.newScopedSelect().
		Where("accounts_address in (select address from dataset)")
	if opts.UsePIT() {
		selectRowsQuery = selectRowsQuery.
			ModelTableExpr(h.store.GetPrefixedRelationName("moves")).
			DistinctOn("accounts_address, asset").
			Column("accounts_address", "asset")
		if property == "volumes" {
			selectRowsQuery = selectRowsQuery.
				ColumnExpr("first_value(post_commit_volumes) over (partition by (accounts_address, asset) order by seq desc) as volumes").
				Where("insertion_date <= ?", opts.PIT)
		} else {
			selectRowsQuery = selectRowsQuery.
				ColumnExpr("first_value(post_commit_effective_volumes) over (partition by (accounts_address, asset) order by effective_date desc, seq desc) as volumes").
				Where("effective_date <= ?", opts.PIT)
		}
	} else {
		selectRowsQuery = selectRowsQuery.
			ModelTableExpr(h.store.GetPrefixedRelationName("accounts_volumes")).
			Column("asset", "accounts_address").
			ColumnExpr("(input, output)::" + h.store.GetPrefixedRelationName("volumes") + " as volumes")
	}

	return h.store.db.NewSelect().
		With("rows", selectRowsQuery).
		ModelTableExpr("rows").
		Column("accounts_address").
		ColumnExpr("public.aggregate_objects(json_build_object(asset, json_build_object('input', (volumes).inputs, 'output', (volumes).outputs))::jsonb) as ?", bun.Ident(alias)).
		Group("accounts_address"), &common.JoinCondition{
		Left:  "address",
		Right: "accounts_address",
	}, nil
}

var _ common.RepositoryHandler[any] = accountsResourceHandler{}
