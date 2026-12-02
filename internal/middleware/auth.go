package middleware

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

// AgentAuth lets through only requests carrying the shared agent token.
// Without it anyone could register a node and receive users' prompts.
func AgentAuth(token string, next http.Handler) http.Handler {
	want := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || len(want) == 0 || subtle.ConstantTimeCompare([]byte(got), want) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			w.Write([]byte(`{"error":"agent token required"}` + "\n"))
			return
		}
		next.ServeHTTP(w, r)
	})
}
