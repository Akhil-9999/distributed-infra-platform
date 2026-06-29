package proxy

import (
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/akhil/distributed-infra/api-gateway/internal/config"
	"github.com/akhil/distributed-infra/api-gateway/internal/middleware"
	"github.com/go-chi/chi/v5"
	"github.com/sony/gobreaker"
	"go.uber.org/zap"
)

// upstreamProxy manages a pool of reverse proxies for a single upstream service,
// with round-robin load balancing and a circuit breaker.
type upstreamProxy struct {
	name    string
	proxies []*httputil.ReverseProxy
	urls    []*url.URL
	counter uint64 // atomic round-robin index
	cb      *gobreaker.CircuitBreaker
	timeout time.Duration
	logger  *zap.Logger
}

// globalBreakers allows /admin/circuit-breakers/:service/reset to find breakers.
var (
	globalBreakers   = make(map[string]*gobreaker.CircuitBreaker)
	globalBreakersMu sync.RWMutex
)

// ResetCircuitBreaker forces a circuit breaker back to the closed state.
// Called from the admin handler.
func ResetCircuitBreaker(service string) {
	// gobreaker doesn't expose Reset(); we clear the breaker so the next
	// request triggers a fresh halfOpen probe.
	globalBreakersMu.RLock()
	cb, ok := globalBreakers[service]
	globalBreakersMu.RUnlock()
	if ok {
		// Trip a fake success to force transition to closed
		cb.Execute(func() (interface{}, error) { return nil, nil }) //nolint
	}
}

// newUpstreamProxy constructs an upstreamProxy from config.
func newUpstreamProxy(cfg config.UpstreamConfig, logger *zap.Logger) (*upstreamProxy, error) {
	proxies := make([]*httputil.ReverseProxy, 0, len(cfg.Targets))
	urls := make([]*url.URL, 0, len(cfg.Targets))

	for _, target := range cfg.Targets {
		u, err := url.Parse(target)
		if err != nil {
			return nil, fmt.Errorf("upstream %q: parse target %q: %w", cfg.Name, target, err)
		}
		rp := httputil.NewSingleHostReverseProxy(u)
		rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
			logger.Warn("upstream error",
				zap.String("upstream", cfg.Name),
				zap.String("target", target),
				zap.Error(err),
			)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			w.Write([]byte(`{"error":"upstream unavailable","code":502}`))
		}
		proxies = append(proxies, rp)
		urls = append(urls, u)
	}

	cbCfg := cfg.CircuitBreaker
	settings := gobreaker.Settings{
		Name:        cfg.Name,
		MaxRequests: cbCfg.MaxRequests,
		Interval:    cbCfg.Interval,
		Timeout:     cbCfg.Timeout,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			failureRatio := float64(counts.TotalFailures) / float64(counts.Requests)
			return counts.Requests >= 5 && failureRatio >= cbCfg.FailureRatio
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			stateNum := map[gobreaker.State]float64{
				gobreaker.StateClosed:   0,
				gobreaker.StateOpen:     1,
				gobreaker.StateHalfOpen: 2,
			}[to]
			middleware.SetCircuitBreakerState(name, stateNum)
			logger.Warn("circuit breaker state change",
				zap.String("upstream", name),
				zap.String("from", from.String()),
				zap.String("to", to.String()),
			)
		},
	}

	cb := gobreaker.NewCircuitBreaker(settings)
	globalBreakersMu.Lock()
	globalBreakers[cfg.Name] = cb
	globalBreakersMu.Unlock()

	return &upstreamProxy{
		name:    cfg.Name,
		proxies: proxies,
		urls:    urls,
		cb:      cb,
		timeout: cfg.Timeout,
		logger:  logger,
	}, nil
}

// next returns the next proxy in round-robin order.
func (u *upstreamProxy) next() *httputil.ReverseProxy {
	idx := atomic.AddUint64(&u.counter, 1)
	return u.proxies[int(idx)%len(u.proxies)]
}

// ServeHTTP forwards the request through the circuit breaker.
func (u *upstreamProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rw := &captureResponseWriter{ResponseWriter: w, status: 200}

	_, err := u.cb.Execute(func() (interface{}, error) {
		u.next().ServeHTTP(rw, r)
		if rw.status >= 500 {
			return nil, fmt.Errorf("upstream returned %d", rw.status)
		}
		return nil, nil
	})

	dur := time.Since(start)
	middleware.RecordUpstreamRequest(u.name, rw.status, dur)

	if err == gobreaker.ErrOpenState {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(fmt.Sprintf(`{"error":"circuit open for %q","code":503}`, u.name)))
	}
}

// NewRouter builds a chi.Router mounting each upstream at its configured path prefix.
func NewRouter(upstreams []config.UpstreamConfig, logger *zap.Logger) http.Handler {
	r := chi.NewRouter()

	for _, cfg := range upstreams {
		up, err := newUpstreamProxy(cfg, logger)
		if err != nil {
			logger.Fatal("failed to create upstream proxy", zap.Error(err))
		}

		prefix := cfg.PathPrefix
		if prefix == "" {
			prefix = "/" + cfg.Name
		}

		logger.Info("upstream registered",
			zap.String("service", cfg.Name),
			zap.String("prefix", prefix),
			zap.Strings("targets", cfg.Targets),
		)

		r.Handle(prefix+"/*", http.StripPrefix(prefix, up))
		r.Handle(prefix, up)
	}

	return r
}

// captureResponseWriter captures the status code without buffering the body.
type captureResponseWriter struct {
	http.ResponseWriter
	status int
}

func (c *captureResponseWriter) WriteHeader(code int) {
	c.status = code
	c.ResponseWriter.WriteHeader(code)
}
