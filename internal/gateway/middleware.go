package gateway

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ─── Context Keys ───────────────────────────────────────────────────────────

type ctxKey string

const (
	ctxUserID    ctxKey = "user_id"
	ctxAPITier   ctxKey = "api_tier"
	ctxAPIKey    ctxKey = "api_key"
	ctxRequestID ctxKey = "request_id"
)

type authData struct {
	userID  string
	apiTier string
	apiKey  string
}

func setAuthCtx(r *http.Request, ad *authData) *http.Request {
	ctx := context.WithValue(r.Context(), ctxKey("auth"), ad)
	return r.WithContext(ctx)
}

func getAuth(r *http.Request) *authData {
	ad, _ := r.Context().Value(ctxKey("auth")).(*authData)
	return ad
}

// UserIDFromContext extracts the authenticated user ID.
func UserIDFromContext(ctx context.Context) string {
	ad, _ := ctx.Value(ctxKey("auth")).(*authData)
	if ad == nil {
		return ""
	}
	return ad.userID
}

// ─── API Key Store ──────────────────────────────────────────────────────────

// APIKey represents a registered API credential.
type APIKey struct {
	Key         string   `yaml:"key" json:"key"`
	Secret      string   `yaml:"secret" json:"secret"` // hex-encoded
	UserID      string   `yaml:"user_id" json:"user_id"`
	IPWhitelist []string `yaml:"ip_whitelist,omitempty" json:"ip_whitelist,omitempty"`
	Tier        string   `yaml:"tier" json:"tier"`
}

// APIKeyStore holds registered API keys.
type APIKeyStore struct {
	mu   sync.RWMutex
	keys map[string]*APIKey
}

// NewAPIKeyStore creates an APIKeyStore and populates it with the given keys.
func NewAPIKeyStore(keys []APIKey) *APIKeyStore {
	s := &APIKeyStore{keys: make(map[string]*APIKey)}
	for i := range keys {
		k := keys[i]
		s.keys[k.Key] = &k
	}
	return s
}

// Lookup returns the APIKey for the given key value, or nil.
func (s *APIKeyStore) Lookup(keyValue string) *APIKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.keys[keyValue]
}

// ─── HMAC Signature ─────────────────────────────────────────────────────────

func computeSignature(secretHex, payload string) string {
	secret, _ := hex.DecodeString(secretHex)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(payload))
	return hex.EncodeToString(mac.Sum(nil))
}

func verifySignature(secretHex, timestamp, method, path, body, clientSig string) bool {
	expected := computeSignature(secretHex, timestamp+method+path+body)
	return hmac.Equal([]byte(expected), []byte(clientSig))
}

// ─── Rate Limiter ───────────────────────────────────────────────────────────

type RateLimit struct {
	Rate  float64 `yaml:"rate" json:"rate"`
	Burst float64 `yaml:"burst" json:"burst"`
}

type tokenBucket struct {
	limit      RateLimit
	tokens     float64
	lastUpdate time.Time
}

func newTokenBucket(limit RateLimit) *tokenBucket {
	return &tokenBucket{
		limit:      limit,
		tokens:     limit.Burst,
		lastUpdate: time.Now(),
	}
}

func (tb *tokenBucket) consume() bool {
	now := time.Now()
	elapsed := now.Sub(tb.lastUpdate).Seconds()
	tb.tokens = math.Min(tb.limit.Burst, tb.tokens+elapsed*tb.limit.Rate)
	tb.lastUpdate = now
	if tb.tokens >= 1 {
		tb.tokens--
		return true
	}
	return false
}

type rateLimiter struct {
	mu      sync.Mutex
	limits  map[string]RateLimit
	buckets map[string]*tokenBucket
}

func newRateLimiter(limits map[string]RateLimit) *rateLimiter {
	return &rateLimiter{
		limits:  limits,
		buckets: make(map[string]*tokenBucket),
	}
}

func (rl *rateLimiter) allow(keyValue, tier string) bool {
	limit, ok := rl.limits[tier]
	if !ok {
		limit = rl.limits["basic"]
	}
	rl.mu.Lock()
	defer rl.mu.Unlock()
	tb, ok := rl.buckets[keyValue]
	if !ok {
		tb = newTokenBucket(limit)
		rl.buckets[keyValue] = tb
	}
	return tb.consume()
}

// startCleanup periodically removes stale rate limiter entries.
func (rl *rateLimiter) startCleanup(interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range ticker.C {
			rl.mu.Lock()
			now := time.Now()
			for k, tb := range rl.buckets {
				if now.Sub(tb.lastUpdate) > interval {
					delete(rl.buckets, k)
				}
			}
			rl.mu.Unlock()
		}
	}()
}

// ─── IP Extraction ──────────────────────────────────────────────────────────

func extractIP(r *http.Request) string {
	if fwd := r.Header.Get("X-Forwarded-For"); fwd != "" {
		if idx := strings.IndexByte(fwd, ','); idx > 0 {
			return strings.TrimSpace(fwd[:idx])
		}
		return strings.TrimSpace(fwd)
	}
	addr := r.RemoteAddr
	if idx := strings.LastIndexByte(addr, ':'); idx > 0 {
		return addr[:idx]
	}
	return addr
}

// ─── JSON Helpers ───────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, Response{Success: false, Error: msg})
}

// ─── Body Reading ───────────────────────────────────────────────────────────

func readAndRestoreBody(r *http.Request, maxSize int64) ([]byte, error) {
	r.Body = http.MaxBytesReader(nil, r.Body, maxSize)
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	return bodyBytes, nil
}

// ─── Middleware: Request ID ─────────────────────────────────────────────────

func RequestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rid := r.Header.Get("X-Request-ID")
		if rid == "" {
			rid = strconv.FormatInt(time.Now().UnixNano(), 36)
		}
		w.Header().Set("X-Request-ID", rid)
		ctx := context.WithValue(r.Context(), ctxRequestID, rid)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func requestID(r *http.Request) string {
	id, _ := r.Context().Value(ctxRequestID).(string)
	return id
}

// ─── Middleware: Panic Recovery ─────────────────────────────────────────────

func RecoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				slog.Error("panic recovered",
					"panic", rec,
					"method", r.Method,
					"path", r.URL.Path,
					"request_id", requestID(r),
				)
				writeError(w, http.StatusInternalServerError, "internal server error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// ─── Middleware: CORS ───────────────────────────────────────────────────────

// CORSConfig holds CORS settings.
type CORSConfig struct {
	AllowedOrigins []string `yaml:"allowed_origins" json:"allowed_origins"`
	AllowedMethods []string `yaml:"allowed_methods" json:"allowed_methods"`
	AllowedHeaders []string `yaml:"allowed_headers" json:"allowed_headers"`
	MaxAge         int      `yaml:"max_age" json:"max_age"`
}

func CORSMiddleware(cfg CORSConfig) func(http.Handler) http.Handler {
	allowOrigin := strings.Join(cfg.AllowedOrigins, ", ")
	allowMethods := strings.Join(cfg.AllowedMethods, ", ")
	allowHeaders := strings.Join(cfg.AllowedHeaders, ", ")
	maxAge := strconv.Itoa(cfg.MaxAge)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", allowOrigin)
			w.Header().Set("Access-Control-Allow-Methods", allowMethods)
			w.Header().Set("Access-Control-Allow-Headers", allowHeaders)
			w.Header().Set("Access-Control-Max-Age", maxAge)

			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// ─── Middleware: Structured Logging ─────────────────────────────────────────

func LoggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		lw := &loggingWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(lw, r)
		slog.Info("request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", lw.status,
			"latency", time.Since(start).String(),
			"ip", extractIP(r),
			"request_id", requestID(r),
		)
	})
}

type loggingWriter struct {
	http.ResponseWriter
	status int
}

func (lw *loggingWriter) WriteHeader(code int) {
	lw.status = code
	lw.ResponseWriter.WriteHeader(code)
}

// ─── Middleware: Authentication ─────────────────────────────────────────────

// AuthConfig holds authentication settings.
type AuthConfig struct {
	SignatureWindowSec int                `yaml:"signature_window_sec" json:"signature_window_sec"`
	RateLimits         map[string]RateLimit `yaml:"rate_limits" json:"rate_limits"`
}

// AuthMiddleware validates API key + HMAC signature and injects user context.
func AuthMiddleware(store *APIKeyStore, publicPaths []string, windowSec int) func(http.Handler) http.Handler {
	publicSet := make(map[string]bool, len(publicPaths))
	for _, p := range publicPaths {
		publicSet[p] = true
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Skip auth for public paths and WebSocket.
			if publicSet[r.URL.Path] || r.URL.Path == "/ws" {
				next.ServeHTTP(w, r)
				return
			}

			apiKey := r.Header.Get("X-API-Key")
			signature := r.Header.Get("X-Signature")
			timestampStr := r.Header.Get("X-Timestamp")

			if apiKey == "" || signature == "" || timestampStr == "" {
				writeError(w, http.StatusUnauthorized, "missing X-API-Key, X-Signature, or X-Timestamp header")
				return
			}

			// Validate timestamp.
			ts, err := strconv.ParseInt(timestampStr, 10, 64)
			if err != nil {
				writeError(w, http.StatusUnauthorized, "invalid X-Timestamp format")
				return
			}
			if abs64(time.Now().Unix()-ts) > int64(windowSec) {
				writeError(w, http.StatusUnauthorized, "timestamp expired")
				return
			}

			// Look up key.
			key := store.Lookup(apiKey)
			if key == nil {
				writeError(w, http.StatusUnauthorized, "invalid api key")
				return
			}

			// Read body for POST/PUT signature verification.
			var bodyStr string
			if r.Body != nil && (r.Method == http.MethodPost || r.Method == http.MethodPut) {
				bodyBytes, err := readAndRestoreBody(r, 1<<20)
				if err != nil {
					writeError(w, http.StatusBadRequest, "failed to read request body")
					return
				}
				bodyStr = string(bodyBytes)
			}

			// Verify signature (include query string in path).
			fullPath := r.URL.Path
			if r.URL.RawQuery != "" {
				fullPath += "?" + r.URL.RawQuery
			}
			if !verifySignature(key.Secret, timestampStr, r.Method, fullPath, bodyStr, signature) {
				writeError(w, http.StatusUnauthorized, "invalid signature")
				return
			}

			// IP whitelist.
			if len(key.IPWhitelist) > 0 {
				clientIP := extractIP(r)
				allowed := false
				for _, ip := range key.IPWhitelist {
					if ip == clientIP {
						allowed = true
						break
					}
				}
				if !allowed {
					writeError(w, http.StatusForbidden, "ip not in whitelist")
					return
				}
			}

			next.ServeHTTP(w, setAuthCtx(r, &authData{
				userID:  key.UserID,
				apiTier: key.Tier,
				apiKey:  key.Key,
			}))
		})
	}
}

// ─── Middleware: Rate Limit ─────────────────────────────────────────────────

func RateLimitMiddleware(rl *rateLimiter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ad := getAuth(r)
			if ad == nil {
				next.ServeHTTP(w, r)
				return
			}
			if !rl.allow(ad.apiKey, ad.apiTier) {
				writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func abs64(x int64) int64 {
	if x < 0 {
		return -x
	}
	return x
}
