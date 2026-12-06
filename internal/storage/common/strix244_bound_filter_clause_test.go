package common

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/pgdialect"

	"github.com/formancehq/go-libs/v5/pkg/query"

	"github.com/formancehq/ledger/internal/queries"
)

// strix244StubHandler resolves filters the way the ledger handlers do:
//   - "address" is bound (`address = ?`);
//   - "legacy" writes its value into the clause text with no args, like the
//     pre-fix address filter, to prove the where template is not parsed again;
//   - "metadata[...]" is bound as a jsonb document.
type strix244StubHandler struct {
	db *bun.DB
}

func (h strix244StubHandler) Schema() queries.EntitySchema {
	return queries.EntitySchema{Fields: map[string]queries.Field{
		"address":  queries.NewStringField(),
		"legacy":   queries.NewStringField(),
		"metadata": queries.NewStringMapField(),
	}}
}

func (h strix244StubHandler) BuildDataset(_ RepositoryHandlerBuildContext[any]) (*bun.SelectQuery, error) {
	return h.db.NewSelect().TableExpr("accounts").Column("address", "legacy", "metadata"), nil
}

func (h strix244StubHandler) ResolveFilter(_ ResourceQuery[any], _ string, property string, value any) (string, []any, error) {
	switch {
	case property == "address":
		return "address = ?", []any{value}, nil
	case property == "legacy":
		return "legacy = '" + strings.ReplaceAll(value.(string), "'", "''") + "'", nil, nil
	case MetadataRegex.MatchString(property):
		match := MetadataRegex.FindAllStringSubmatch(property, 3)
		return "metadata @> ?", []any{map[string]any{match[0][1]: value}}, nil
	}
	return "", nil, NewErrInvalidQuery("invalid filter property %s", property)
}

func (h strix244StubHandler) Project(_ ResourceQuery[any], q *bun.SelectQuery) (*bun.SelectQuery, error) {
	return q.ColumnExpr("*"), nil
}

func (h strix244StubHandler) Expand(_ ResourceQuery[any], _ string) (*bun.SelectQuery, *JoinCondition, error) {
	return nil, nil, nil
}

func strix244BuildWhere(t *testing.T, builder query.Builder) string {
	t.Helper()
	// No connection is opened: the query is only rendered.
	db := bun.NewDB(&sql.DB{}, pgdialect.New())
	repo := NewResourceRepository[map[string]any, any](strix244StubHandler{db: db})

	q, err := repo.buildFilteredDataset(ResourceQuery[any]{Builder: builder})
	require.NoError(t, err)

	sql := q.String()
	idx := strings.Index(sql, "dataset WHERE ")
	require.GreaterOrEqual(t, idx, 0, sql)
	return sql[idx+len("dataset WHERE "):]
}

// TestStrix244FilterClausesAreBoundIndependently pins the mechanism of
// buildFilteredDataset: each clause gets only its own arguments, and the text of
// a clause (even one that still embeds a value) is never scanned again for
// placeholders, so a `?`/`?N`/`?Name` sequence cannot take the argument of
// another clause.
func TestStrix244FilterClausesAreBoundIndependently(t *testing.T) {
	t.Parallel()

	for _, value := range []string{"x?0", "x?", "x?1", "x?TableAlias", `x\?`, "x'?0'", "x?0' or '1'='1"} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()

			escaped := strings.ReplaceAll(value, "'", "''")

			t.Run("unbound clause text is not parsed again", func(t *testing.T) {
				t.Parallel()
				where := strix244BuildWhere(t, query.And(
					query.Match("legacy", value),
					query.Match("metadata[stage]", "bbb"),
				))
				require.Equal(t, `((legacy = '`+escaped+`') and (metadata @> '{"stage":"bbb"}'))`, where)
			})

			t.Run("bound value in any position", func(t *testing.T) {
				t.Parallel()
				where := strix244BuildWhere(t, query.Or(
					query.Match("metadata[stage]", "aaa"),
					query.Not(query.Match("address", value)),
					query.Match("metadata[stage]", "bbb"),
				))
				require.Equal(t,
					`((metadata @> '{"stage":"aaa"}') or (not (address = '`+escaped+`')) or (metadata @> '{"stage":"bbb"}'))`,
					where)
			})
		})
	}
}
