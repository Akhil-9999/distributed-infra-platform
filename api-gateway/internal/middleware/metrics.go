package middleware

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	httpRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "gateway",
		Name:      "http_requests_total",
		Help:      "Total number of HTTP requests processed by the gateway.",
	}, []string{"method", "path", "status"})

	httpRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "gateway",
		Name:      "http_request_duration_seconds",
		Help:      "Latency distribution of HTTP requests.",
		Buckets:   []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
	}, []string{"method", "path"})

	httpRequestSize = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "gateway",
		Name:      "http_request_size_bytes",
		Help:      "Size distribution of incoming HTTP request bodies.",
		Buckets:   prometheus.ExponentialBuckets(64, 4, 10),
	}, []string{"method"})

	upstreamRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "gateway",
		Name:      "upstream_requests_total",
		Help:      "Total requests forwarded to each upstream service.",
	}, []string{"upstream", "status"})

	upstreamLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "gateway",
		Name:      "upstream_request_duration_seconds",
		Help:      "Latency of upstream service calls.",
		Buckets:   []float64{.01, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"upstream"})

	rateLimitHits = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "gateway",
		Name:      "rate_limit_hits_total",
		Help:      "Number of requests rejected by the rate limiter.",
	}, []string{"tier"}) // tier: "global" | "client"

	circuitBreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "gateway",
		Name:      "circuit_breaker_state",
		Help:      "Current circuit breaker state (0=closed, 1=open, 2=half-open).",
	}, []string{"upstream"})

	activeConnections = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "gateway",
		Name:      "active_connections",
		Help:      "Number of currently active client connections.",
	})
)

// responseWriter wraps http.ResponseWriter to capture status code and bytes written.
type responseWriter struct {
	http.ResponseWriter
	status       int
	bytesWritten int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.status = code
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseWriter) Write(b []byte) (int, error) {
	n, err := rw.ResponseWriter.Write(b)
	rw.bytesWritten += n
	return n, err
}

// Metrics returns a middleware that records Prometheus metrics for every request.
func Metrics() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()

			activeConnections.Inc()
			defer activeConnections.Dec()

			rw := &responseWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rw, r)

			dur := time.Since(start).Seconds()
			status := strconv.Itoa(rw.status)

			httpRequestsTotal.WithLabelValues(r.Method, normalizePath(r.URL.Path), status).Inc()
			httpRequestDuration.WithLabelValues(r.Method, normalizePath(r.URL.Path)).Observe(dur)
			httpRequestSize.WithLabelValues(r.Method).Observe(float64(r.ContentLength))
		})
	}
}

// RecordUpstreamRequest records latency and status for an upstream call.
// Called by the proxy layer after each upstream response.
func RecordUpstreamRequest(upstream string, status int, dur time.Duration) {
	upstreamRequestsTotal.WithLabelValues(upstream, strconv.Itoa(status)).Inc()
	upstreamLatency.WithLabelValues(upstream).Observe(dur.Seconds())
}

// RecordRateLimitHit increments the rate limit counter for the given tier.
func RecordRateLimitHit(tier string) {
	rateLimitHits.WithLabelValues(tier).Inc()
}

// SetCircuitBreakerState records the state of a circuit breaker (0/1/2).
func SetCircuitBreakerState(upstream string, state float64) {
	circuitBreakerState.WithLabelValues(upstream).Set(state)
}

// normalizePath replaces high-cardinality path segments with placeholders
// so Prometheus labels don't explode (e.g., /v1/users/12345 → /v1/users/:id).
func normalizePath(path string) string {
	// Simple heuristic: replace numeric segments with :id
	out := make([]byte, 0, len(path))
	i := 0
	for i < len(path) {
		if path[i] == '/' {
			out = append(out, '/')
			i++
			j := i
			for j < len(path) && path[j] != '/' {
				j++
			}
			seg := path[i:j]
			if isNumeric(seg) || isUUID(seg) {
				out = append(out, []byte(":id")...)
			} else {
				out = append(out, []byte(seg)...)
			}
			i = j
		} else {
			out = append(out, path[i])
			i++
		}
	}
	return string(out)
}

func isNumeric(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return len(s) > 0
}

func isUUID(s string) bool {
	return len(s) == 36 && s[8] == '-' && s[13] == '-' && s[18] == '-' && s[23] == '-'
}
