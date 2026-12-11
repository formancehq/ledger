//go:build e2e

package cluster

import (
	"encoding/json"
	"net/http"

	. "github.com/onsi/ginkgo/v2"
)

// writeJSONBody encodes v as the body of a stub HTTP server response. The
// handler runs on a server goroutine, where a Ginkgo assertion would panic
// without GinkgoRecover, so an encoding failure is reported to GinkgoWriter
// and surfaces as a decode error in the client under test.
func writeJSONBody(w http.ResponseWriter, v any) {
	if err := json.NewEncoder(w).Encode(v); err != nil {
		GinkgoWriter.Printf("encode stub response: %v\n", err)
	}
}
