package grpc

import (
	"github.com/formancehq/ledger/v3/internal/pkg/publicconfig"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// ledgerInfoReadStream projects only public read responses, after current or
// checkpoint selection and pagination. Controller/worker values stay intact.
type ledgerInfoReadStream struct {
	servicepb.BucketService_ListLedgersServer

	redactor *publicconfig.Service
}

func (s ledgerInfoReadStream) Send(info *commonpb.LedgerInfo) error {
	return s.BucketService_ListLedgersServer.Send(publicconfig.Redact(s.redactor, info))
}
