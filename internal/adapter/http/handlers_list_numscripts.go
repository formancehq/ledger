package http

import (
	"net/http"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// handleListNumscripts handles GET /{ledgerName}/numscripts to list the greatest
// version of every numscript for a ledger, paged by name.
func (s *Server) handleListNumscripts(w http.ResponseWriter, r *http.Request) {
	ledgerName, ok := requireLedgerName(w, r)
	if !ok {
		return
	}

	opts, ok := parsePageOptions(w, r)
	if !ok {
		return
	}

	page, err := s.backend.ListNumscripts(r.Context(), &servicepb.ListNumscriptsRequest{Ledger: ledgerName, Options: opts})
	if err != nil {
		handleError(w, r, err)

		return
	}

	scripts, links, ok := drainPage(w, r, page)
	if !ok {
		return
	}

	writePageOK(w, r, scripts, links)
}
