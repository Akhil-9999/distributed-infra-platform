package middleware

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/akhil/distributed-infra/api-gateway/internal/config"
)

type contextKey string

const (
	ContextKeyPrincipal contextKey = "principal"
)

// Principal holds the verified identity attached to a request.
type Principal struct {
	Subject  string
	Service  string
	IsAdmin  bool
	AuthType string // "jwt" | "apikey"
}

// Auth returns a middleware that verifies either a JWT (Bearer token) or
// an API key (X-Api-Key header). Requests that pass skip_paths bypass auth.
func Auth(cfg config.AuthConfig) func(http.Handler) http.Handler {
	skipSet := make(map[string]bool, len(cfg.SkipPaths))
	for _, p := range cfg.SkipPaths {
		skipSet[p] = true
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if skipSet[r.URL.Path] {
				next.ServeHTTP(w, r)
				return
			}

			principal, err := authenticate(r, cfg)
			if err != nil {
				authError(w, err.Error())
				return
			}

			ctx := context.WithValue(r.Context(), ContextKeyPrincipal, principal)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// AdminAuth is a lightweight middleware for /admin/* routes that checks
// a static bearer token. It must be layered after Auth.
func AdminAuth(token string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if bearer != token {
				authError(w, "admin access denied")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// authenticate tries JWT first, then API key.
func authenticate(r *http.Request, cfg config.AuthConfig) (*Principal, error) {
	// Try JWT
	if authHeader := r.Header.Get("Authorization"); strings.HasPrefix(authHeader, "Bearer ") {
		token := strings.TrimPrefix(authHeader, "Bearer ")
		return verifyJWT(token, cfg.JWTSecret)
	}

	// Try API key
	if apiKey := r.Header.Get("X-Api-Key"); apiKey != "" {
		if svc, ok := cfg.APIKeys[apiKey]; ok {
			return &Principal{Subject: apiKey, Service: svc, AuthType: "apikey"}, nil
		}
		return nil, ErrInvalidAPIKey
	}

	return nil, ErrMissingCredentials
}

// ---- Minimal HS256 JWT implementation (no third-party JWT library) --------

var (
	ErrMissingCredentials = authErr("missing credentials")
	ErrInvalidAPIKey      = authErr("invalid API key")
	ErrInvalidToken       = authErr("invalid token")
	ErrTokenExpired       = authErr("token expired")
)

type authErr string

func (e authErr) Error() string { return string(e) }

type jwtClaims struct {
	Sub string `json:"sub"`
	Svc string `json:"svc"`
	Adm bool   `json:"adm"`
	Exp int64  `json:"exp"`
	Iat int64  `json:"iat"`
}

func verifyJWT(token, secret string) (*Principal, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, ErrInvalidToken
	}

	// Verify signature: HMAC-SHA256 over header.payload
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(parts[0] + "." + parts[1]))
	expected := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(expected), []byte(parts[2])) {
		return nil, ErrInvalidToken
	}

	// Decode claims
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalidToken
	}
	var claims jwtClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil, ErrInvalidToken
	}

	if claims.Exp != 0 && time.Now().Unix() > claims.Exp {
		return nil, ErrTokenExpired
	}

	return &Principal{
		Subject:  claims.Sub,
		Service:  claims.Svc,
		IsAdmin:  claims.Adm,
		AuthType: "jwt",
	}, nil
}

func authError(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("WWW-Authenticate", `Bearer realm="api-gateway"`)
	w.WriteHeader(http.StatusUnauthorized)
	w.Write([]byte(`{"error":"` + msg + `","code":401}`))
}
