package query_test

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

func identity(s string) string { return s }

func drain(t *testing.T, page query.Page[string]) []string {
	t.Helper()

	rows := []string{}

	for {
		row, err := page.Next()
		if errors.Is(err, io.EOF) {
			return rows
		}

		require.NoError(t, err)

		rows = append(rows, row)
	}
}

func token(key string, back bool) string {
	return pagecursor.Cursor{Key: key, Back: back}.Encode()
}

func TestPaginateSorted(t *testing.T) {
	t.Parallel()

	all := []string{"a", "b", "c", "d", "e"}

	for _, tc := range []struct {
		name           string
		cursor         string
		reverse        bool
		rows           []string
		next, previous string
	}{
		{name: "first page", rows: []string{"a", "b"}, next: token("b", false)},
		{name: "forward resumed", cursor: token("b", false), rows: []string{"c", "d"}, next: token("d", false), previous: token("c", true)},
		{name: "forward tail", cursor: token("d", false), rows: []string{"e"}, previous: token("e", true)},
		{name: "forward past the end", cursor: token("e", false), rows: []string{}, previous: token("", true)},
		{name: "back to the head", cursor: token("c", true), rows: []string{"a", "b"}, next: token("b", false)},
		{name: "back with more before", cursor: token("e", true), rows: []string{"c", "d"}, next: token("d", false), previous: token("c", true)},
		{name: "last page", cursor: token("", true), rows: []string{"d", "e"}, previous: token("d", true)},
		{name: "back before the head", cursor: token("a", true), rows: []string{}, next: token("", false)},
		{name: "reverse first page", reverse: true, rows: []string{"e", "d"}, next: token("d", false)},
		{name: "reverse resumed", reverse: true, cursor: token("d", false), rows: []string{"c", "b"}, next: token("b", false), previous: token("c", true)},
		{name: "reverse back", reverse: true, cursor: token("c", true), rows: []string{"e", "d"}, next: token("d", false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			req, err := query.ParsePageRequest(&commonpb.ListOptions{PageSize: 2, Cursor: tc.cursor, Reverse: tc.reverse})
			require.NoError(t, err)

			page, err := query.PaginateSorted(cursor.NewSliceCursor(all), req, identity)
			require.NoError(t, err)

			require.Equal(t, tc.rows, drain(t, page))

			next, previous := page.Links()
			require.Equal(t, tc.next, next, "next")
			require.Equal(t, tc.previous, previous, "previous")
		})
	}
}

func TestPaginateExactFitHasNoNextPage(t *testing.T) {
	t.Parallel()

	req, err := query.ParsePageRequest(&commonpb.ListOptions{PageSize: 2})
	require.NoError(t, err)

	page := query.Paginate(cursor.NewSliceCursor([]string{"a", "b"}), req, identity)
	require.Equal(t, []string{"a", "b"}, drain(t, page))

	next, previous := page.Links()
	require.Empty(t, next)
	require.Empty(t, previous)
}

// countingCursor records how many rows were pulled and whether it was closed.
type countingCursor struct {
	cursor.Cursor[string]

	reads  int
	closed bool
}

func (c *countingCursor) Next() (string, error) {
	c.reads++

	return c.Cursor.Next()
}

func (c *countingCursor) Close() error {
	c.closed = true

	return nil
}

func TestPaginateReadsAtMostOnePeekRow(t *testing.T) {
	t.Parallel()

	for _, back := range []bool{false, true} {
		src := &countingCursor{Cursor: cursor.NewSliceCursor([]string{"a", "b", "c", "d", "e"})}

		page := query.Paginate[string](src, query.PageRequest{Cursor: pagecursor.Cursor{Back: back}, Size: 2}, identity)
		require.Len(t, drain(t, page), 2)
		require.Equal(t, 3, src.reads, "back=%v", back)

		require.NoError(t, page.Close())
		require.True(t, src.closed)
	}
}

func TestPaginateEmptyKeyPublishesNoLink(t *testing.T) {
	t.Parallel()

	page := query.Paginate(cursor.NewSliceCursor([]string{"a", "b", "c"}), query.PageRequest{Size: 2}, func(string) string { return "" })
	require.Len(t, drain(t, page), 2)

	next, previous := page.Links()
	require.Empty(t, next)
	require.Empty(t, previous)
}

type failingCursor struct {
	rows []string
	err  error
}

func (c *failingCursor) Next() (string, error) {
	if len(c.rows) == 0 {
		return "", c.err
	}

	row := c.rows[0]
	c.rows = c.rows[1:]

	return row, nil
}

func (c *failingCursor) Close() error { return nil }

func TestPaginatePropagatesSourceErrors(t *testing.T) {
	t.Parallel()

	boom := errors.New("boom")

	forward := query.Paginate[string](&failingCursor{rows: []string{"a"}, err: boom}, query.PageRequest{Size: 2}, identity)
	row, err := forward.Next()
	require.NoError(t, err)
	require.Equal(t, "a", row)
	_, err = forward.Next()
	require.ErrorIs(t, err, boom)

	back := query.Paginate[string](&failingCursor{rows: []string{"a"}, err: boom}, query.PageRequest{Cursor: pagecursor.Cursor{Back: true}, Size: 2}, identity)
	_, err = back.Next()
	require.ErrorIs(t, err, boom)

	_, err = query.PaginateSorted[string](&failingCursor{err: boom}, query.PageRequest{Reverse: true, Size: 2}, identity)
	require.ErrorIs(t, err, boom)
}

func TestParsePageRequest(t *testing.T) {
	t.Parallel()

	req, err := query.ParsePageRequest(nil)
	require.NoError(t, err)
	require.Equal(t, query.PageRequest{Size: query.DefaultPageSize}, req)
	require.Equal(t, query.DefaultPageSize+1, req.FetchSize())

	req, err = query.ParsePageRequest(&commonpb.ListOptions{PageSize: query.MaxPageSize + 5, Cursor: token("k", true), Reverse: true})
	require.NoError(t, err)
	require.Equal(t, query.PageRequest{Cursor: pagecursor.Cursor{Key: "k", Back: true}, Size: query.MaxPageSize, Reverse: false}, req)

	_, err = query.ParsePageRequest(&commonpb.ListOptions{Cursor: "!!!"})
	var invalid *query.ErrInvalidCursor
	require.ErrorAs(t, err, &invalid)
}
