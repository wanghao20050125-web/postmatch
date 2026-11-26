package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAdminGuard(t *testing.T) {
	t.Parallel()
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	cases := []struct {
		name, token, remote, auth string
		want                      int
	}{
		{"no token, loopback", "", "127.0.0.1:1", "", 200},
		{"no token, ipv6 loopback", "", "[::1]:1", "", 200},
		{"no token, remote", "", "10.0.0.8:1", "", 403},
		{"token, remote, valid", "s3cret", "10.0.0.8:1", "Bearer s3cret", 200},
		{"token, loopback, missing", "s3cret", "127.0.0.1:1", "", 401},
		{"token, wrong", "s3cret", "10.0.0.8:1", "Bearer nope", 401},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := &Server{AdminToken: tc.token}
			req := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
			req.RemoteAddr = tc.remote
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rec := httptest.NewRecorder()
			s.requireAdmin(ok).ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("got %d want %d", rec.Code, tc.want)
			}
		})
	}
}

func TestAPIToken(t *testing.T) {
	t.Parallel()
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	s := &Server{APIToken: "tok"}
	for auth, want := range map[string]int{"": 401, "Bearer tok": 200, "Bearer x": 401, "tok": 401} {
		req := httptest.NewRequest(http.MethodGet, "/v1/stats", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		s.requireAPI(ok).ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("auth %q: got %d want %d", auth, rec.Code, want)
		}
	}
	open := &Server{}
	rec := httptest.NewRecorder()
	open.requireAPI(ok).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/stats", nil))
	if rec.Code != 200 {
		t.Fatal("no token configured must allow")
	}
}

func TestKeyedLimiter(t *testing.T) {
	t.Parallel()
	k := NewKeyedLimiter(1, 3, 100)
	allowed := 0
	for range 10 {
		if k.Allow(42) {
			allowed++
		}
	}
	if allowed != 3 {
		t.Fatalf("burst 3: allowed %d", allowed)
	}
	if !k.Allow(43) {
		t.Fatal("other keys must be independent")
	}
	// Memory bound: idle keys evicted, table never exceeds maxKeys.
	small := NewKeyedLimiter(1, 1, 10)
	small.idle = time.Nanosecond
	for i := range 1000 {
		small.Allow(int64(i))
	}
	if small.Len() > 10 {
		t.Fatalf("limiter leaked keys: %d", small.Len())
	}
}
