package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAgentAuth(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for _, tc := range []struct {
		name, token, header string
		want                int
	}{
		{"right token", "s3cret-token-0123", "Bearer s3cret-token-0123", http.StatusNoContent},
		{"no header", "s3cret-token-0123", "", http.StatusUnauthorized},
		{"wrong token", "s3cret-token-0123", "Bearer s3cret-token-0124", http.StatusUnauthorized},
		{"prefix of token", "s3cret-token-0123", "Bearer s3cret", http.StatusUnauthorized},
		{"not bearer", "s3cret-token-0123", "Basic s3cret-token-0123", http.StatusUnauthorized},
		{"server has no token", "", "Bearer ", http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/nodes/heartbeat", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()
			AgentAuth(tc.token, ok).ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("status %d, want %d", rec.Code, tc.want)
			}
		})
	}
}
