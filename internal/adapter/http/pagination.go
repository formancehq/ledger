package http

import (
	"net/http"

	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

// parsePageOptions parses the pageSize, cursor and reverse query parameters
// into the paging part of a ListOptions, writing a 400 on a malformed value.
// The controller serving the page decodes the cursor again; checking it here
// keeps the decode error in the response.
func parsePageOptions(w http.ResponseWriter, r *http.Request) (*commonpb.ListOptions, bool) {
	opts, _, ok := parsePageOptionsCursor(w, r)

	return opts, ok
}

// parseDecimalPageOptions is parsePageOptions for endpoints keyed by a
// decimal id.
func parseDecimalPageOptions(w http.ResponseWriter, r *http.Request) (*commonpb.ListOptions, bool) {
	opts, c, ok := parsePageOptionsCursor(w, r)
	if !ok {
		return nil, false
	}

	if _, err := query.CursorUint64(c); err != nil {
		writeBadRequest(w, "INVALID_REQUEST", err)

		return nil, false
	}

	return opts, true
}

func parsePageOptionsCursor(w http.ResponseWriter, r *http.Request) (*commonpb.ListOptions, pagecursor.Cursor, bool) {
	size, ok := parsePageSize(w, r)
	if !ok {
		return nil, pagecursor.Cursor{}, false
	}

	token := r.URL.Query().Get("cursor")

	c, err := query.DecodeCursor(token)
	if err != nil {
		writeBadRequest(w, "INVALID_REQUEST", err)

		return nil, pagecursor.Cursor{}, false
	}

	return &commonpb.ListOptions{
		PageSize: size,
		Cursor:   token,
		Reverse:  queryParamBool(r, "reverse"),
	}, c, true
}

// pageLinks are the adjacent-page tokens of a paged list response. HasMore
// is set iff Next is.
type pageLinks struct {
	Next     string
	Previous string
	HasMore  bool
}

// pagedResponse is the body of a paged list response.
type pagedResponse struct {
	Data     any    `json:"data"`
	Next     string `json:"next,omitempty"`
	Previous string `json:"previous,omitempty"`
	HasMore  bool   `json:"hasMore"`
}

// drainPage drains a page and returns its rows with its links. It writes the
// error response and returns false when the page fails.
func drainPage[T any](w http.ResponseWriter, r *http.Request, page query.Page[T]) ([]T, pageLinks, bool) {
	rows, ok := drainCursor(w, r, page)
	if !ok {
		return nil, pageLinks{}, false
	}

	next, previous := page.Links()

	return rows, pageLinks{Next: next, Previous: previous, HasMore: next != ""}, true
}

// writePageOK writes a 200 paged list response. The body is marshaled before
// any header is written, so a marshal failure is a clean 500.
func writePageOK(w http.ResponseWriter, r *http.Request, data any, links pageLinks) {
	writeCheckedJSONResponse(w, r, pagedResponse{Data: data, Next: links.Next, Previous: links.Previous, HasMore: links.HasMore}, func(value any) ([]byte, error) {
		return json.MarshalWithOptions(value, responseJSONOptions(r))
	})
}
