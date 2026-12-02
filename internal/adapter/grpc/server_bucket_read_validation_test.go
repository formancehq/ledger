package grpc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestReadRequestsRejectMissingStructuralInputsBeforeController(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		call func(*BucketServiceServerImpl) error
		want string
	}{
		{
			name: "metadata schema ledger",
			call: func(server *BucketServiceServerImpl) error {
				_, err := server.GetMetadataSchemaStatus(context.Background(), &servicepb.GetMetadataSchemaStatusRequest{})

				return err
			},
			want: "ledger name is required",
		},
		{
			name: "prepared query list ledger",
			call: func(server *BucketServiceServerImpl) error {
				_, err := server.ListPreparedQueries(context.Background(), &servicepb.ListPreparedQueriesRequest{})

				return err
			},
			want: "ledger name is required",
		},
		{
			name: "prepared query execution ledger",
			call: func(server *BucketServiceServerImpl) error {
				_, err := server.ExecutePreparedQuery(context.Background(), &servicepb.ExecutePreparedQueryRequest{QueryName: "query"})

				return err
			},
			want: "ledger name is required",
		},
		{
			name: "prepared query execution name",
			call: func(server *BucketServiceServerImpl) error {
				_, err := server.ExecutePreparedQuery(context.Background(), &servicepb.ExecutePreparedQueryRequest{Ledger: "ledger"})

				return err
			},
			want: "prepared query name is required",
		},
		{
			name: "index id",
			call: func(server *BucketServiceServerImpl) error {
				_, err := server.GetIndex(context.Background(), &servicepb.GetIndexRequest{})

				return err
			},
			want: "id is required",
		},
		{
			name: "index entry status id",
			call: func(server *BucketServiceServerImpl) error {
				_, err := server.GetIndexEntryStatus(context.Background(), &servicepb.GetIndexEntryStatusRequest{})

				return err
			},
			want: "id is required",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			server := &BucketServiceServerImpl{ctrl: NewMockController(gomock.NewController(t))}
			err := tt.call(server)
			require.ErrorContains(t, err, tt.want)
		})
	}
}
