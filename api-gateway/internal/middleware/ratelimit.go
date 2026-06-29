package middleware

import (
	"net/http"
	"sync"

	"github.com/akhil/distributed-infra/api-gateway/internal/config"
	"golang.org/x/time/rate"
)

// perClientLimiter wraps a rate.Limiter with an LRU-style last-seen tracker.
type perClientLimiter struct {
	limiter *rate.Limiter
}

// rateLimiter holds a global limiter plus per-client limiters.
type rateLimiter struct {
	global  *rate.Limiter
	clients map[string]*perClientLimiter
	mu      sync.Mutex
	rps     rate.Limit
	burst   int
}

// RateLimit returns a middleware that enforces two-tier rate limiting:
//  1. A global token bucket (all requests combined)
//  2. A per-client token bucket keyed by X-Forwarded-For or RemoteAddr
//
// Requests that exceed either limit receive 429 Too Many Requests.
func RateLimit(cfg config.RateLimitConfig) func(http.Handler) http.Handler {
	rl := &rateLimiter{
		global:  rate.NewLimiter(rate.Limit(cfg.RequestsPerSecond), cfg.BurstSize),
		clients: make(map[string]*perClientLimiter),
		rps:     rate.Limit(cfg.PerClientRPS),
		burst:   cfg.PerClientRPS * 2,
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// 1. Global limiter
			if !rl.global.Allow() {
				rateLimitExceeded(w, "global rate limit exceeded")
				return
			}

			// 2. Per-client limiter
			client := clientKey(r)
			if !rl.clientAllow(client) {
				rateLimitExceeded(w, "per-client rate limit exceeded")
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func (rl *rateLimiter) clientAllow(key string) bool {
	if rl.rps == 0 {
		return true
	}
	rl.mu.Lock()
	cl, ok := rl.clients[key]
	if !ok {
		cl = &perClientLimiter{limiter: rate.NewLimiter(rl.rps, rl.burst)}
		rl.clients[key] = cl
	}
	rl.mu.Unlock()
	return cl.limiter.Allow()
}

func clientKey(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		return xff
	}
	return r.RemoteAddr
}

func rateLimitExceeded(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After", "1")
	w.WriteHeader(http.StatusTooManyRequests)
	w.Write([]byte(`{"error":"` + msg + `","code":429}`))
}
