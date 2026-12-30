package grpc

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestValidateListOptions(t *testing.T) {
	t.Parallel()

	full := ListOptionsSupport{Filter: true, Reverse: true, CheckpointID: true}
	none := ListOptionsSupport{}

	t.Run("nil opts → no error", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, ValidateListOptions(nil, none))
	})

	t.Run("filter not supported → InvalidArgument", func(t *testing.T) {
		t.Parallel()
		err := ValidateListOptions(&commonpb.ListOptions{Filter: &commonpb.QueryFilter{}}, none)
		require.Error(t, err)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("reverse not supported → InvalidArgument", func(t *testing.T) {
		t.Parallel()
		err := ValidateListOptions(&commonpb.ListOptions{Reverse: true}, none)
		require.Error(t, err)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("checkpoint_id not supported → InvalidArgument", func(t *testing.T) {
		t.Parallel()
		err := ValidateListOptions(
			&commonpb.ListOptions{Read: &commonpb.ReadOptions{CheckpointId: 42}},
			none,
		)
		require.Error(t, err)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("everything supported → no error even with all fields set", func(t *testing.T) {
		t.Parallel()
		err := ValidateListOptions(&commonpb.ListOptions{
			Filter:  &commonpb.QueryFilter{},
			Reverse: true,
			Read:    &commonpb.ReadOptions{CheckpointId: 42},
		}, full)
		require.NoError(t, err)
	})
}
