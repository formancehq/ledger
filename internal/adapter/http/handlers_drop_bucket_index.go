package http

import "net/http"

func (s *Server) handleDropBucketIndex(w http.ResponseWriter, r *http.Request) {
	s.dropIndex(w, r, "")
}
