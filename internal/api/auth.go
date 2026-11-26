package api

import (
	"crypto/subtle"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

func bearerOK(r *http.Request, token string) bool {
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ok && subtle.ConstantTimeCompare([]byte(got), []byte(token)) == 1
}

func isLoopback(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (s *Server) requireAPI(h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.APIToken != "" && !bearerOK(r, s.APIToken) {
			writeErr(w, http.StatusUnauthorized, "missing or invalid bearer token")
			return
		}
		h(w, r)
	})
}

func (s *Server) requireAdmin(h http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.AdminToken != "" {
			if !bearerOK(r, s.AdminToken) {
				writeErr(w, http.StatusUnauthorized, "admin token required")
				return
			}
		} else if !isLoopback(r) {
			writeErr(w, http.StatusForbidden, "admin endpoints are loopback-only unless -admin-token is set")
			return
		}
		h(w, r)
	})
}

// KeyedLimiter is a per-key token bucket with bounded memory: idle keys are
// evicted when the table exceeds maxKeys. Lock covers only map operations.
type KeyedLimiter struct {
	rps     rate.Limit
	burst   int
	maxKeys int
	idle    time.Duration

	mu sync.Mutex
	m  map[int64]*keyedEntry
}

type keyedEntry struct {
	lim  *rate.Limiter
	seen time.Time
}

// NewKeyedLimiter creates a limiter allowing rps per key with burst.
func NewKeyedLimiter(rps float64, burst, maxKeys int) *KeyedLimiter {
	return &KeyedLimiter{rps: rate.Limit(rps), burst: max(burst, 1), maxKeys: maxKeys, idle: time.Minute, m: map[int64]*keyedEntry{}}
}

// Allow reports whether key may proceed now.
func (k *KeyedLimiter) Allow(key int64) bool {
	now := time.Now()
	k.mu.Lock()
	e, ok := k.m[key]
	if !ok {
		if len(k.m) >= k.maxKeys {
			k.evictLocked(now)
		}
		e = &keyedEntry{lim: rate.NewLimiter(k.rps, k.burst)}
		k.m[key] = e
	}
	e.seen = now
	k.mu.Unlock()
	return e.lim.AllowN(now, 1)
}

// evictLocked drops idle keys; if all are active, drops arbitrary ones so
// memory stays bounded (an evicted key just gets a fresh full bucket).
func (k *KeyedLimiter) evictLocked(now time.Time) {
	for key, e := range k.m {
		if now.Sub(e.seen) > k.idle {
			delete(k.m, key)
		}
	}
	for key := range k.m {
		if len(k.m) < k.maxKeys {
			break
		}
		delete(k.m, key)
	}
}

// Len returns the number of tracked keys.
func (k *KeyedLimiter) Len() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.m)
}
