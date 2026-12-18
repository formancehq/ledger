package grpc

import (
	"context"
	"errors"
	"testing"

	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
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

func TestGetTransactionAllowsMirroredIDZero(t *testing.T) {
	t.Parallel()

	controller := NewMockController(gomock.NewController(t))
	transaction := &commonpb.Transaction{Id: 0}
	controller.EXPECT().GetTransaction(gomock.Any(), "ledger", uint64(0)).Return(transaction, nil)
	server := &BucketServiceServerImpl{ctrl: controller}

	response, err := server.GetTransaction(t.Context(), &servicepb.GetTransactionRequest{Ledger: "ledger"})
	if err != nil || response.GetTransaction() != transaction {
		t.Fatalf("expected mirrored transaction zero, got response %v, error %v", response, err)
	}

	missing := commonpb.NewNotFoundError("transaction 0 not found")
	controller.EXPECT().GetTransaction(gomock.Any(), "ledger", uint64(0)).Return(nil, missing)
	response, err = server.GetTransaction(t.Context(), &servicepb.GetTransactionRequest{Ledger: "ledger"})
	if response != nil || !errors.Is(err, missing) {
		t.Fatalf("expected not-found lookup for missing transaction zero, got response %v, error %v", response, err)
	}
}
