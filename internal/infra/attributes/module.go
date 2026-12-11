package attributes

import (
	"reflect"

	"go.uber.org/fx"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	commonpb "github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Attributes holds all attribute types used in the ledger.
// Each instance has its own pre-allocated key buffer for thread-safe concurrent access.
type Attributes struct {
		Volume:             NewAttribute[*raftcmdpb.VolumePair](dal.SubAttrVolume),
		Metadata:           NewAttribute[*ledgerpb.MetadataValue](dal.SubAttrMetadata),
		References:         NewAttribute[*commonpb.TransactionReferenceValue](dal.SubAttrReference),
		Ledger:             NewAttribute[*ledgerpb.LedgerInfo](dal.SubAttrLedger),
		Boundary:           NewAttribute[*raftcmdpb.LedgerBoundaries](dal.SubAttrBoundary),
		Transaction:        NewAttribute[*commonpb.TransactionState](dal.SubAttrTransaction),
		SinkConfig:         NewAttribute[*ledgerpb.SinkConfig](dal.SubAttrSinkConfig),
		NumscriptVersion:   NewAttribute[*commonpb.NumscriptVersionValue](dal.SubAttrNumscriptVersion),
		NumscriptContent:   NewAttribute[*ledgerpb.NumscriptInfo](dal.SubAttrNumscriptContent),
		PreparedQuery:      NewAttribute[*ledgerpb.PreparedQuery](dal.SubAttrPreparedQuery),
		LedgerMetadata:     NewAttribute[*ledgerpb.MetadataValue](dal.SubAttrLedgerMetadata),
		Index:              NewAttribute[*ledgerpb.Index](dal.SubAttrIndex),
		AccountIncarnation: NewAttribute[*commonpb.AccountIncarnation](dal.SubAttrAccountIncarnation),
