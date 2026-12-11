package commonpb

import "github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

var NewSignedBigInt = ledgerpb.NewSignedBigInt

type FailureDetails_SigningKeyAlreadyExists = ledgerpb.FailureDetails_SigningKeyAlreadyExists
type SigningKeyAlreadyExistsDetails = ledgerpb.SigningKeyAlreadyExistsDetails
type HTTPMetadataValue = ledgerpb.HTTPMetadataValue

const ErrorReason_ERROR_REASON_SIGNING_KEY_ALREADY_EXISTS = ledgerpb.ErrorReason_ERROR_REASON_SIGNING_KEY_ALREADY_EXISTS

var MetadataToHTTPMap = ledgerpb.MetadataToHTTPMap
var AccountMetadataToHTTPMap = ledgerpb.AccountMetadataToHTTPMap
var MetadataValueToTypedAny = ledgerpb.MetadataValueToTypedAny

var BigIntegerMarshalers = ledgerpb.BigIntegerMarshalers
