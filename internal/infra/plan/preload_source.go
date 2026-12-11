package plan

import (
	"io"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type preloadSource struct {
	open func() (*dal.ReadHandle, error)
}

func (s preloadSource) Get(key []byte) ([]byte, io.Closer, error) {
	holder, err := s.open()
	if err != nil {
		return nil, nil, err
	}

	return holder.Get(key)
}
