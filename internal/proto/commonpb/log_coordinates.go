package commonpb

// LogWithoutSequence returns the stored log value. Its immutable payload is shared.
func LogWithoutSequence(m *Log) *Log {
	stored := &Log{
		Payload:           m.GetPayload(),
		ResponseSignature: m.GetResponseSignature(),
	}
	stored.ProtoReflect().SetUnknown(m.ProtoReflect().GetUnknown())

	return stored
}
