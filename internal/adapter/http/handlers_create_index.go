package http

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/formancehq/ledger/v3/internal/adapter/json"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// createIndexBody is the JSON body accepted on POST /{ledgerName}/indexes.
// The id field carries the target IndexID in canonical form
// (e.g. "metadata:TARGET_TYPE_ACCOUNT:color", "tx_builtin:TX_BUILTIN_INDEX_TIMESTAMP").
type createIndexBody struct {
	ID           string `json:"id"`
	ControllerID string `json:"controllerId"`
}

// createIndexResult is the JSON payload returned in the 201 response body.
// The id is the canonical form of the created IndexID (round-trip normalized
// from the request), so REST-only clients can obtain the exact identifier to
// use on the subsequent GET/DELETE routes without re-deriving it themselves.
type createIndexResult struct {
	ID string `json:"id"`
}

// handleCreateIndex handles POST /{ledgerName}/indexes to create a new
// index on a ledger. The request body carries the canonical form of the
// target IndexID; the FSM starts the backfill on the next apply.
func (s *Server) handleCreateIndex(w http.ResponseWriter, r *http.Request) {
	ledgerName, ok := requireLedgerName(w, r)
	if !ok {
		return
	}
	s.createIndex(w, r, ledgerName)
}

func (s *Server) createIndex(w http.ResponseWriter, r *http.Request, ledgerName string) {
	var body createIndexBody
	if err := json.UnmarshalRead(r.Body, &body); err != nil {
		writeBadRequest(w, "INVALID_REQUEST", fmt.Errorf("invalid request body: %w", err))

		return
	}

	if body.ID == "" {
		writeBadRequest(w, "INVALID_REQUEST", errors.New("id is required"))

		return
	}

	id, err := indexes.ParseCanonical(body.ID)
	if err != nil {
		writeBadRequest(w, "INVALID_REQUEST", err)

		return
	}

	logs, err := s.applyUnsigned(r.Context(), r.Header.Get("Idempotency-Key"), &servicepb.Request{
		Type: &servicepb.Request_CreateIndex{
			CreateIndex: &servicepb.CreateIndexRequest{
				Ledger:       ledgerName,
				Id:           id,
				ControllerId: body.ControllerID,
			},
		},
	})
	if err != nil {
		handleError(w, r, err)

		return
	}

	details := map[string]any{"ledger": ledgerName}
	entry := exactlyOneLog("create-index", logs, details)
	if ledgerName == "" && entry.GetPayload().GetCreateBucketIndex() == nil ||
		ledgerName != "" && entry.GetPayload().GetApply().GetLog().GetData().GetCreateIndex() == nil {
		panic(unexpectedLogPayload("create-index", entry, details))
	}
	if queryParamBool(r, "skipResponse") {
		writeMutationCreated(w, r, entry, nil)

		return
	}

	// Return the canonical id (round-trip normalized via indexes.Canonical) so
	// REST clients get the exact identifier for the follow-up GET/DELETE routes.
	writeCreated(w, r, createIndexResult{ID: indexes.Canonical(id)})
}
