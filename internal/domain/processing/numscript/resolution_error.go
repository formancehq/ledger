package numscript

// SimulationReadError reports a failed storage read during preparation.
// Its partial journal cannot be replayed as a complete VM trace.
type SimulationReadError struct {
	Cause error
}

func (e *SimulationReadError) Error() string { return e.Cause.Error() }
func (e *SimulationReadError) Unwrap() error { return e.Cause }
