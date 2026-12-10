//go:build e2e

package cluster

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMockV2ServerIsolatesReusedSourceAddress(t *testing.T) {
	t.Parallel()

	previous := newMockV2Server()
	previousPath := strings.TrimPrefix(previous.URL(), previous.srv.URL)
	previous.Close()
	replacement := newMockV2Server()
	t.Cleanup(replacement.Close)

	// Route the old worker's source path to the replacement, as happens when
	// the OS assigns the old listener's address to a later fixture.
	stale := httptest.NewRecorder()
	replacement.handler(stale, httptest.NewRequest(http.MethodGet, previousPath+"/v2/default/logs", nil))
	require.Equal(t, http.StatusNotFound, stale.Code)
	require.Zero(t, replacement.requestCount())

	// Its own worker must still reach the source and affect the teardown
	// observable; rejecting every request would hide a worker that never stops.
	current := httptest.NewRecorder()
	replacement.handler(current, httptest.NewRequest(http.MethodGet, replacement.URL()+"/v2/default/logs", nil))
	require.Equal(t, http.StatusOK, current.Code)
	require.Equal(t, 1, replacement.requestCount())
}

func TestAuthMockV2ServerIsolatesReusedSourceAddress(t *testing.T) {
	t.Parallel()

	previous := newMockV2Server()
	previousPath := strings.TrimPrefix(previous.URL(), previous.srv.URL)
	previous.Close()
	replacement := newAuthMockV2Server("fixture-token")
	t.Cleanup(replacement.Close)

	stale := httptest.NewRecorder()
	replacement.handler(stale, httptest.NewRequest(http.MethodGet, previousPath+"/v2/default/logs", nil))
	require.Equal(t, http.StatusNotFound, stale.Code)
	require.Zero(t, replacement.authenticatedRequests())
	require.Zero(t, replacement.unauthenticatedRequests())

	current := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, replacement.URL()+"/v2/default/logs", nil)
	request.Header.Set("Authorization", "Bearer fixture-token")
	replacement.handler(current, request)
	require.Equal(t, http.StatusOK, current.Code)
	require.Equal(t, int64(1), replacement.authenticatedRequests())

	unauthorized := httptest.NewRecorder()
	replacement.handler(unauthorized, httptest.NewRequest(http.MethodGet, replacement.URL()+"/v2/default/logs", nil))
	require.Equal(t, http.StatusUnauthorized, unauthorized.Code)
	require.Equal(t, int64(1), replacement.unauthenticatedRequests())
}
