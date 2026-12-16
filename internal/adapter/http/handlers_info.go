package http

import (
	"encoding/json"
	"net/http"

	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/pkg/grpcprotocol"
)

// infoResponse is the flat JSON body of GET /_info (camelCase, unwrapped to
// match the platform _info convention).
type infoResponse struct {
	Version         string `json:"version"`
	Commit          string `json:"commit"`
	BuildDate       string `json:"buildDate"`
	GoVersion       string `json:"goVersion"`
	ProtocolVersion string `json:"protocolVersion"`
}

// infoHandler returns an unauthenticated handler reporting the server build
// metadata. The payload is written directly (not via writeOK) so it is not
// wrapped in BaseResponse, matching the issue spec and the _info convention.
func infoHandler(info version.Info) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(infoResponse{
			Version:         info.Version,
			Commit:          info.Commit,
			BuildDate:       info.BuildDate,
			GoVersion:       info.GoVersion,
			ProtocolVersion: grpcprotocol.Version,
		}); err != nil {
			// Best effort: status 200 and Content-Type are already sent, and
			// this static payload only fails to encode on a broken connection,
			// so there is nothing actionable left to do.
			return
		}
	}
}
