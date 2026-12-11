package clusterpb

import "github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

type BeginDrainRequest = ledgerpb.BeginDrainRequest
type EndDrainRequest = ledgerpb.EndDrainRequest
type GetDrainStatusRequest = ledgerpb.GetDrainStatusRequest
type BeginDrainResponse = ledgerpb.BeginDrainResponse
type EndDrainResponse = ledgerpb.EndDrainResponse
type DrainStatus = ledgerpb.DrainStatus

type BackupHistoryEntry = ledgerpb.BackupHistoryEntry
type DataVolumeBreakdown = ledgerpb.DataVolumeBreakdown
type DataVolumeCategory = ledgerpb.DataVolumeCategory
type GetBackupStatusRequest = ledgerpb.GetBackupStatusRequest
type GetBackupStatusResponse = ledgerpb.GetBackupStatusResponse
type GetDataVolumeBreakdownRequest = ledgerpb.GetDataVolumeBreakdownRequest
type ListBackupHistoryRequest = ledgerpb.ListBackupHistoryRequest
type ListBackupHistoryResponse = ledgerpb.ListBackupHistoryResponse
type StartBackupResponse = ledgerpb.StartBackupResponse
