package http

import (
	"net/http"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// handleListSigningKeys handles GET /signing-keys to list registered
// Ed25519 signing keys, paged by key id.
//
// This route performs a live read (linearizable unless the caller sends
// `X-Consistency: stale`, see readConsistency); signing-key reads are
// live-only on both transports.
func (s *Server) handleListSigningKeys(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePageOptions(w, r)
	if !ok {
		return
	}

	page, err := s.backend.ListSigningKeys(r.Context(), &servicepb.ListSigningKeysRequest{Options: opts})
	if err != nil {
		handleError(w, r, err)

		return
	}

	keys, links, ok := drainPage(w, r, page)
	if !ok {
		return
	}

	writePageOK(w, r, keys, links)
}
