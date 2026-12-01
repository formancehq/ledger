package grpc

import (
	"context"
	"errors"
	"testing"

	"github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestNumscriptReadsRejectMissingInputBeforeOpeningStore(t *testing.T) {
	t.Parallel()

	server := &BucketServiceServerImpl{}
	for _, tc := range []struct {
		name string
		read func() error
		path string
	}{
		{name: "get", read: func() error {
			_, err := server.GetNumscript(context.Background(), &servicepb.GetNumscriptRequest{Ledger: "ledger"})

			return err
		}, path: "name"},
		{name: "versions", read: func() error {
			_, err := server.ListNumscriptVersions(context.Background(), &servicepb.ListNumscriptVersionsRequest{Ledger: "ledger"})

			return err
		}, path: "name"},
		{name: "usage", read: func() error {
			_, err := server.GetTemplateUsage(context.Background(), &servicepb.GetTemplateUsageRequest{Ledger: "ledger"})

			return err
		}, path: "name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var fieldError *proto.FieldError
			if err := tc.read(); !errors.As(err, &fieldError) || fieldError.Path != tc.path {
				t.Fatalf("expected %s validation error before store access, got %v", tc.path, err)
			}
		})
	}
}
