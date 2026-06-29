package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/akhil/distributed-infra/api-gateway/internal/config"
	"github.com/akhil/distributed-infra/api-gateway/internal/middleware"
	"github.com/akhil/distributed-infra/api-gateway/internal/proxy"
	"github.com/akhil/distributed-infra/api-gateway/pkg/health"
	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

func main() {
	// Initialize logger
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	// Load configuration
	cfg, err := config.Load("config.yaml")
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
	}

	// Build router
	r := chi.NewRouter()

	// Core middleware stack
	r.Use(chimiddleware.RequestID)
	r.Use(chimiddleware.RealIP)
	r.Use(middleware.Logger(logger))
	r.Use(middleware.Recoverer(logger))
	r.Use(middleware.Metrics())
	r.Use(middleware.RateLimit(cfg.RateLimit))
	r.Use(middleware.Auth(cfg.Auth))
	r.Use(middleware.Cors(cfg.CORS))

	// Health & metrics endpoints (unauthenticated)
	r.Handle("/metrics", promhttp.Handler())
	r.Mount("/health", health.NewRouter())

	// API routes — versioned
	r.Mount("/v1", proxy.NewRouter(cfg.Upstreams, logger))

	// Admin routes
	r.Mount("/admin", adminRouter(cfg, logger))

	srv := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Port),
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// Graceful shutdown
	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		logger.Info("gateway starting", zap.Int("port", cfg.Port))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("server error", zap.Error(err))
		}
	}()

	<-done
	logger.Info("shutting down gracefully...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("shutdown error", zap.Error(err))
	}
	logger.Info("server stopped")
}

func adminRouter(cfg *config.Config, logger *zap.Logger) http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.AdminAuth(cfg.Auth.AdminToken))

	r.Get("/config", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"upstreams":%d,"ratelimit_rps":%d}`,
			len(cfg.Upstreams), cfg.RateLimit.RequestsPerSecond)
	})

	r.Post("/circuit-breakers/{service}/reset", func(w http.ResponseWriter, r *http.Request) {
		service := chi.URLParam(r, "service")
		proxy.ResetCircuitBreaker(service)
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, `{"reset":true,"service":%q}`, service)
	})

	return r
}
