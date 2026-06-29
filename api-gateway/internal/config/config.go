package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the root configuration object for the API Gateway.
type Config struct {
	Port      int              `yaml:"port"`
	RateLimit RateLimitConfig  `yaml:"rate_limit"`
	Auth      AuthConfig       `yaml:"auth"`
	CORS      CORSConfig       `yaml:"cors"`
	Upstreams []UpstreamConfig `yaml:"upstreams"`
}

type RateLimitConfig struct {
	// RequestsPerSecond is the global token-bucket rate across all clients.
	RequestsPerSecond int `yaml:"requests_per_second"`
	// BurstSize is the maximum burst above the steady-state rate.
	BurstSize int `yaml:"burst_size"`
	// PerClientRPS caps each individual client (keyed by IP or API key).
	PerClientRPS int `yaml:"per_client_rps"`
}

type AuthConfig struct {
	// JWTSecret is the HMAC secret for verifying HS256 tokens.
	JWTSecret string `yaml:"jwt_secret"`
	// APIKeys maps key → service name; used as a fallback to JWT.
	APIKeys map[string]string `yaml:"api_keys"`
	// AdminToken is checked on /admin/* routes.
	AdminToken string `yaml:"admin_token"`
	// SkipPaths are request paths that bypass auth entirely.
	SkipPaths []string `yaml:"skip_paths"`
}

type CORSConfig struct {
	AllowedOrigins []string `yaml:"allowed_origins"`
	AllowedMethods []string `yaml:"allowed_methods"`
	AllowedHeaders []string `yaml:"allowed_headers"`
	MaxAge         int      `yaml:"max_age_seconds"`
}

// UpstreamConfig defines a single backend service the gateway proxies to.
type UpstreamConfig struct {
	// Name is the logical service identifier, also used for metrics labels.
	Name string `yaml:"name"`
	// PathPrefix is the /v1/<prefix> mount point.
	PathPrefix string `yaml:"path_prefix"`
	// Targets are the backend addresses in round-robin rotation.
	Targets []string `yaml:"targets"`
	// Timeout is the per-request deadline for upstream calls.
	Timeout time.Duration `yaml:"timeout"`
	// CircuitBreaker holds breaker policy settings.
	CircuitBreaker CircuitBreakerConfig `yaml:"circuit_breaker"`
	// StripPrefix removes the gateway path prefix before forwarding.
	StripPrefix bool `yaml:"strip_prefix"`
}

type CircuitBreakerConfig struct {
	// MaxRequests allowed in half-open state.
	MaxRequests uint32 `yaml:"max_requests"`
	// Interval is the rolling window for failure counting.
	Interval time.Duration `yaml:"interval"`
	// Timeout is how long the breaker stays open before attempting recovery.
	Timeout time.Duration `yaml:"timeout"`
	// FailureRatio triggers opening when >= this fraction of requests fail.
	FailureRatio float64 `yaml:"failure_ratio"`
}

// Load reads and validates configuration from a YAML file.
// Environment variable overrides are applied after parsing:
//
//	GATEWAY_PORT, GATEWAY_JWT_SECRET, GATEWAY_ADMIN_TOKEN
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	// Environment overrides (secrets should never live in files at runtime)
	if v := os.Getenv("GATEWAY_PORT"); v != "" {
		fmt.Sscanf(v, "%d", &cfg.Port)
	}
	if v := os.Getenv("GATEWAY_JWT_SECRET"); v != "" {
		cfg.Auth.JWTSecret = v
	}
	if v := os.Getenv("GATEWAY_ADMIN_TOKEN"); v != "" {
		cfg.Auth.AdminToken = v
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) validate() error {
	if c.Port == 0 {
		c.Port = 8080
	}
	if c.RateLimit.RequestsPerSecond == 0 {
		c.RateLimit.RequestsPerSecond = 1000
	}
	if c.RateLimit.BurstSize == 0 {
		c.RateLimit.BurstSize = 200
	}
	if len(c.Upstreams) == 0 {
		return fmt.Errorf("at least one upstream must be configured")
	}
	for i, u := range c.Upstreams {
		if u.Name == "" {
			return fmt.Errorf("upstream[%d]: name is required", i)
		}
		if len(u.Targets) == 0 {
			return fmt.Errorf("upstream %q: targets is required", u.Name)
		}
		if u.Timeout == 0 {
			c.Upstreams[i].Timeout = 10 * time.Second
		}
		if u.CircuitBreaker.Timeout == 0 {
			c.Upstreams[i].CircuitBreaker.Timeout = 30 * time.Second
		}
		if u.CircuitBreaker.FailureRatio == 0 {
			c.Upstreams[i].CircuitBreaker.FailureRatio = 0.5
		}
	}
	return nil
}
