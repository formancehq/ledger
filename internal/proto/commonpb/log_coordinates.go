package commonpb

// WithoutSequence returns the stored log value. Its immutable payload is shared.
func (m *Log) WithoutSequence() *Log {
	return &Log{
		Payload:           m.GetPayload(),
		ResponseSignature: m.GetResponseSignature(),
		unknownFields:     m.unknownFields,
	}
}
