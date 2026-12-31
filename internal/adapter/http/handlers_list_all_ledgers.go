package http

import (
	"net/http"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// handleListAllLedgers handles GET / to list ledgers, paged by name.
func (s *Server) handleListAllLedgers(w http.ResponseWriter, r *http.Request) {
	opts, ok := parsePageOptions(w, r)
	if !ok {
		return
	}

	opts.Filter, ok = parseListFilter(w, r, commonpb.QueryTarget_QUERY_TARGET_LEDGERS)
	if !ok {
		return
	}

	page, err := s.backend.ListLedgers(r.Context(), &servicepb.ListLedgersRequest{Options: opts})
	if err != nil {
		handleError(w, r, err)

		return
	}

	ledgers, links, ok := drainPage(w, r, page)
	if !ok {
		return
	}

	for i, ledger := range ledgers {
		ledgers[i] = redactIfConfigured(s.redactor, ledger)
	}
	writePageOK(w, r, ledgers, links)
}
