package health

import (
	"encoding/json"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
)

// Status represents the health state of a component.
type Status string

const (
	StatusUp   Status = "up"
	StatusDown Status = "down"
)

// CheckFn is a function that tests a component and returns an error if unhealthy.
type CheckFn func() error

// Checker holds a named set of health checks.
type Checker struct {
	mu     sync.RWMutex
	checks map[string]CheckFn
	start  time.Time
}

var defaultChecker = &Checker{
	checks: make(map[string]CheckFn),
	start:  time.Now(),
}

// Register adds a named health check to the default checker.
func Register(name string, fn CheckFn) {
	defaultChecker.mu.Lock()
	defer defaultChecker.mu.Unlock()
	defaultChecker.checks[name] = fn
}

// HealthResponse is the JSON body returned by /health/ready.
type HealthResponse struct {
	Status     Status            `json:"status"`
	Uptime     string            `json:"uptime"`
	Checks     map[string]string `json:"checks"`
	GoRoutines int               `json:"goroutines"`
	MemAllocMB float64           `json:"mem_alloc_mb"`
	Timestamp  time.Time         `json:"timestamp"`
}

// NewRouter returns a handler for /health/live and /health/ready.
func NewRouter() http.Handler {
	r := chi.NewRouter()

	// Liveness: the process is alive (Kubernetes liveness probe).
	r.Get("/live", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"up"}`))
	})

	// Readiness: all dependencies are healthy (Kubernetes readiness probe).
	r.Get("/ready", readinessHandler)

	return r
}

func readinessHandler(w http.ResponseWriter, r *http.Request) {
	defaultChecker.mu.RLock()
	defer defaultChecker.mu.RUnlock()

	checks := make(map[string]string, len(defaultChecker.checks))
	overall := StatusUp

	for name, fn := range defaultChecker.checks {
		if err := fn(); err != nil {
			checks[name] = "down: " + err.Error()
			overall = StatusDown
		} else {
			checks[name] = "up"
		}
	}

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	resp := HealthResponse{
		Status:     overall,
		Uptime:     time.Since(defaultChecker.start).Round(time.Second).String(),
		Checks:     checks,
		GoRoutines: runtime.NumGoroutine(),
		MemAllocMB: float64(mem.Alloc) / 1024 / 1024,
		Timestamp:  time.Now().UTC(),
	}

	w.Header().Set("Content-Type", "application/json")
	if overall == StatusDown {
		w.WriteHeader(http.StatusServiceUnavailable)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	json.NewEncoder(w).Encode(resp)
}
