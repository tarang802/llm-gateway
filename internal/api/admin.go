package api

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
)

// handleAdminDeployments serves breaker and latency state per deployment.
// An empty configured token disables the endpoint (always 401).
func (s *server) handleAdminDeployments(w http.ResponseWriter, r *http.Request) {
	if !s.adminAuthorized(r) || s.deps.Router == nil {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid admin token")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.deps.Router.Snapshot())
}

func (s *server) adminAuthorized(r *http.Request) bool {
	want := s.deps.AdminToken
	if want == "" {
		return false
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}
