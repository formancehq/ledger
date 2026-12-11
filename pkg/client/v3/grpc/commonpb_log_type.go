package grpc

import "github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

type LogType = ledgerpb.LogType

const (
	SetMetadataLogType                   = ledgerpb.SetMetadataLogType
	NewTransactionLogType                = ledgerpb.NewTransactionLogType
	RevertedTransactionLogType           = ledgerpb.RevertedTransactionLogType
	DeleteMetadataLogType                = ledgerpb.DeleteMetadataLogType
	SetMetadataFieldTypeLogType          = ledgerpb.SetMetadataFieldTypeLogType
	RemovedMetadataFieldTypeLogType      = ledgerpb.RemovedMetadataFieldTypeLogType
	OrderSkippedLogType                  = ledgerpb.OrderSkippedLogType
	FillGapLogType                       = ledgerpb.FillGapLogType
	CreateIndexLogType                   = ledgerpb.CreateIndexLogType
	DropIndexLogType                     = ledgerpb.DropIndexLogType
	AddedAccountTypeLogType              = ledgerpb.AddedAccountTypeLogType
	RemovedAccountTypeLogType            = ledgerpb.RemovedAccountTypeLogType
	UpdatedDefaultEnforcementModeLogType = ledgerpb.UpdatedDefaultEnforcementModeLogType
	AccountMetadataUpdatedLogType        = ledgerpb.AccountMetadataUpdatedLogType
)

func LogTypeFromString(name string) (LogType, error) {
	return ledgerpb.LogTypeFromString(name)
}

// GetLogType extracts the type of the given ledger log payload.
func GetLogType(payload *LedgerLogPayload) LogType {
	return ledgerpb.GetLogType(payload)
}

// GetLogTypeFromLog extracts the type of the given ledger log.
func GetLogTypeFromLog(log *LedgerLog) LogType {
	return ledgerpb.GetLogTypeFromLog(log)
}
