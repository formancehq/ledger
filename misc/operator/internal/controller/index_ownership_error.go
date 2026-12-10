package controller

import "fmt"

// indexOwnershipError marks failed evidence collection. Status is an observation,
// never a substitute for an unavailable audit lookup authorizing a deletion.
type indexOwnershipError struct{ err error }

func (e *indexOwnershipError) Error() string {
	return fmt.Sprintf("index ownership evidence unavailable (idempotency_key audit index); dependent drops deferred: %v", e.err)
}
func (e *indexOwnershipError) Unwrap() error { return e.err }
