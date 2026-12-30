package query

import (
	"errors"
	"io"
	"slices"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

// Page is one page of a list read: its rows in requested order, then the
// tokens of the adjacent pages. Links is valid once Next has returned io.EOF.
type Page[T any] interface {
	cursor.Cursor[T]
	Links() (next, previous string)
}

// PageRequest is the decoded paging part of a ListOptions.
type PageRequest struct {
	Cursor pagecursor.Cursor
	// Size is the clamped page size.
	Size uint32
	// Reverse is the order the source must be read in: the requested order
	// with the cursor's direction applied.
	Reverse bool
}

// ParsePageRequest decodes the page token of opts and clamps its page size.
func ParsePageRequest(opts *commonpb.ListOptions) (PageRequest, error) {
	c, err := DecodeCursor(opts.GetCursor())
	if err != nil {
		return PageRequest{}, err
	}

	return PageRequest{
		Cursor:  c,
		Size:    ClampPageSize(opts.GetPageSize()),
		Reverse: c.ReadReverse(opts.GetReverse()),
	}, nil
}

// FetchSize is the number of rows to read from the source: one beyond the
// page, so a further page is detected without a spurious empty round-trip.
func (p PageRequest) FetchSize() uint32 {
	return p.Size + 1
}

// Paginate serves the page p requests from src, which must be read in
// p.Reverse order and resume after p.Cursor.Key. At most p.FetchSize() rows
// are read. keyOf renders a row's position as a cursor key; an empty key
// yields no link through that row.
//
// A forward page streams as it is read. A back page is read in the opposite
// order, so it is buffered (at most p.FetchSize() rows) and served reversed.
func Paginate[T any](src cursor.Cursor[T], p PageRequest, keyOf func(T) string) Page[T] {
	return &page[T]{src: src, req: p, keyOf: keyOf}
}

// PaginateSorted serves p from src, sorted ascending by keyOf and read from
// the start, for collections small enough to be read whole: a reverse read
// collects src and a resumed read skips to the cursor. src is closed on error.
func PaginateSorted[T any](src cursor.Cursor[T], p PageRequest, keyOf func(T) string) (Page[T], error) {
	if p.Reverse {
		reversed, err := cursor.Reverse(src)
		if err != nil {
			return nil, err
		}

		src = reversed
	}

	if key := p.Cursor.Key; key != "" {
		src = cursor.NewSkipWhileCursor(src, func(item T) bool {
			if p.Reverse {
				return keyOf(item) >= key
			}

			return keyOf(item) <= key
		})
	}

	return Paginate(src, p, keyOf), nil
}

type page[T any] struct {
	src   cursor.Cursor[T]
	req   PageRequest
	keyOf func(T) string

	// back holds a back page in requested order once it has been read.
	back     []T
	backRead bool

	count          uint32
	first, last    string
	done           bool
	next, previous string
}

func (p *page[T]) Next() (T, error) {
	var zero T

	if p.done {
		return zero, io.EOF
	}

	if p.req.Cursor.Back {
		return p.nextBack()
	}

	item, err := p.src.Next()
	if errors.Is(err, io.EOF) {
		p.done = true
		p.link(false)

		return zero, io.EOF
	}

	if err != nil {
		return zero, err
	}

	// The (Size+1)th row proves another page exists; it is not served.
	if p.count == p.req.Size {
		p.done = true
		p.link(true)

		return zero, io.EOF
	}

	p.record(item)

	return item, nil
}

func (p *page[T]) nextBack() (T, error) {
	var zero T

	if !p.backRead {
		rows, more, err := p.readBack()
		if err != nil {
			return zero, err
		}

		slices.Reverse(rows)

		for _, row := range rows {
			p.record(row)
		}

		p.back, p.backRead = rows, true
		p.link(more)
	}

	if len(p.back) == 0 {
		p.done = true

		return zero, io.EOF
	}

	item := p.back[0]
	p.back = p.back[1:]

	return item, nil
}

func (p *page[T]) readBack() ([]T, bool, error) {
	var rows []T

	for uint64(len(rows)) < uint64(p.req.FetchSize()) {
		item, err := p.src.Next()
		if errors.Is(err, io.EOF) {
			return rows, false, nil
		}

		if err != nil {
			return nil, false, err
		}

		rows = append(rows, item)
	}

	return rows[:p.req.Size], true, nil
}

func (p *page[T]) record(item T) {
	key := p.keyOf(item)
	if p.count == 0 {
		p.first = key
	}

	p.last = key
	p.count++
}

func (p *page[T]) link(more bool) {
	p.next, p.previous = p.req.Cursor.Links(p.first, p.last, int(p.count), more)
}

func (p *page[T]) Links() (next, previous string) {
	return p.next, p.previous
}

func (p *page[T]) Close() error {
	return p.src.Close()
}
