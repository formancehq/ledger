package commonpb

// WithCoordinates copies the log wrappers that hold the global sequence and
// ledger log date. The result shares the remaining immutable payload.
func (m *Log) WithCoordinates(sequence uint64, date *Timestamp) *Log {
	result := &Log{
		Sequence:          sequence,
		Payload:           m.GetPayload(),
		ResponseSignature: m.GetResponseSignature(),
		unknownFields:     m.unknownFields,
	}
	apply := m.GetPayload().GetApply()
	if log := apply.GetLog(); log != nil {
		result.Payload = &LogPayload{
			Type: &LogPayload_Apply{Apply: &ApplyLedgerLog{
				LedgerName:    apply.GetLedgerName(),
				unknownFields: apply.unknownFields,
				Log: &LedgerLog{
					Data:             log.GetData(),
					Date:             date,
					Id:               log.GetId(),
					PurgedVolumes:    log.GetPurgedVolumes(),
					NewKeptVolumes:   log.GetNewKeptVolumes(),
					EphemeralVolumes: log.GetEphemeralVolumes(),
					PurgedAccounts:   log.GetPurgedAccounts(),
					unknownFields:    log.unknownFields,
				},
			}},
			unknownFields: m.GetPayload().unknownFields,
		}
	}

	return result
}
