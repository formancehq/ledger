package grpc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type fakeCheckStoreStream struct {
	ctx context.Context
}

func (f *fakeCheckStoreStream) Send(*servicepb.CheckStoreEvent) error { return nil }
func (f *fakeCheckStoreStream) SetHeader(metadata.MD) error           { return nil }
func (f *fakeCheckStoreStream) SendHeader(metadata.MD) error          { return nil }
func (f *fakeCheckStoreStream) SetTrailer(metadata.MD)                {}
func (f *fakeCheckStoreStream) Context() context.Context              { return f.ctx }
func (f *fakeCheckStoreStream) SendMsg(any) error                     { return nil }
func (f *fakeCheckStoreStream) RecvMsg(any) error                     { return nil }

func TestCheckStoreRejectsConcurrentInvocation(t *testing.T) {
	t.Parallel()

	impl := &BucketServiceServerImpl{}
	impl.checkStoreActive.Store(true)

	err := impl.CheckStore(&servicepb.CheckStoreRequest{}, &fakeCheckStoreStream{ctx: t.Context()})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
}
