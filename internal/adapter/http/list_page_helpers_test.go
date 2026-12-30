package http

import (
	"io"

	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// fakePage is a query.Page serving fixed rows, then fixed links.
type fakePage[T any] struct {
	rows           []T
	next, previous string
	err            error
	closed         bool
}

// pageOf returns a page of rows with no adjacent pages.
func pageOf[T any](rows []T) *fakePage[T] {
	return &fakePage[T]{rows: rows}
}

// withLinks sets the tokens the page reports once drained.
func (p *fakePage[T]) withLinks(next, previous string) *fakePage[T] {
	p.next, p.previous = next, previous

	return p
}

// failingWith makes the page fail with err once its rows are served.
func (p *fakePage[T]) failingWith(err error) *fakePage[T] {
	p.err = err

	return p
}

func (p *fakePage[T]) Next() (T, error) {
	var zero T

	if len(p.rows) == 0 {
		if p.err != nil {
			return zero, p.err
		}

		return zero, io.EOF
	}

	item := p.rows[0]
	p.rows = p.rows[1:]

	return item, nil
}

func (p *fakePage[T]) Links() (next, previous string) {
	return p.next, p.previous
}

func (p *fakePage[T]) Close() error {
	p.closed = true

	return nil
}

var _ query.Page[int] = (*fakePage[int])(nil)

// unfilteredLedgers matches a ListLedgers request without a filter.
func unfilteredLedgers() gomock.Matcher {
	return gomock.Cond(func(req *servicepb.ListLedgersRequest) bool {
		return req.GetOptions().GetFilter() == nil
	})
}
