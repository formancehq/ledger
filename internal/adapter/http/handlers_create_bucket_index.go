package http

import "net/http"

func (s *Server) handleCreateBucketIndex(w http.ResponseWriter, r *http.Request) {
	s.createIndex(w, r, "")
}
