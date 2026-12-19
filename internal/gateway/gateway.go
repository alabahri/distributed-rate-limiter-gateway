package gateway

import (
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/alabahri/distributed-rate-limiter-gateway/internal/limiter"
)

// Server wires the HybridLimiter into an HTTP reverse proxy and sidecar control API.
type Server struct {
	limiter      *limiter.HybridLimiter
	defaultName  string
	mu           sync.RWMutex
	policies     map[string]limiter.Policy
	proxy        *httputil.ReverseProxy
	mux          *http.ServeMux
	trustXFF     bool
}

// Config configures the HTTP gateway server.
type Config struct {
	UpstreamURL    string
	DefaultPolicy  limiter.Policy
	TrustProxyXFF  bool
}

// NewServer constructs a gateway Server. UpstreamURL may be empty for sidecar-only mode.
func NewServer(hl *limiter.HybridLimiter, cfg Config) (*Server, error) {
	def, err := cfg.DefaultPolicy.Validate()
	if err != nil {
		return nil, fmt.Errorf("invalid default policy: %w", err)
	}
	s := &Server{
		limiter:     hl,
		defaultName: def.Name,
		policies:    map[string]limiter.Policy{def.Name: def},
		mux:         http.NewServeMux(),
		trustXFF:    cfg.TrustProxyXFF,
	}
	if cfg.UpstreamURL != "" {
		u, err := url.Parse(cfg.UpstreamURL)
		if err != nil {
			return nil, fmt.Errorf("invalid upstream URL: %w", err)
		}
		s.proxy = httputil.NewSingleHostReverseProxy(u)
	}
	s.routes()
	return s, nil
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /v1/check", s.handleCheck)
	s.mux.HandleFunc("PUT /v1/policies/{name}", s.handlePutPolicy)
	s.mux.HandleFunc("GET /v1/policies", s.handleListPolicies)
	if s.proxy != nil {
		s.mux.Handle("/", s.RateLimitMiddleware(s.proxy))
	}
}

// Handler returns the root HTTP handler.
func (s *Server) Handler() http.Handler { return s.mux }

// SetPolicy atomically installs or updates a named rate limit policy.
func (s *Server) SetPolicy(p limiter.Policy) error {
	valid, err := p.Validate()
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.policies[valid.Name] = valid
	s.mu.Unlock()
	return nil
}

func (s *Server) getPolicy(name string) limiter.Policy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if name != "" {
		if p, ok := s.policies[name]; ok {
			return p
		}
	}
	return s.policies[s.defaultName]
}

// RateLimitMiddleware enforces per-tenant/API-key/IP rate limits and writes
// standard IETF RateLimit-* and Retry-After headers.
func (s *Server) RateLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenantKey := s.extractKey(r)
		policy := s.getPolicy(r.Header.Get("X-RateLimit-Policy"))
		cost := 1
		if raw := r.Header.Get("X-RateLimit-Cost"); raw != "" {
			if c, err := strconv.Atoi(raw); err == nil && c > 0 {
				cost = c
			}
		}

		d := s.limiter.Check(r.Context(), tenantKey, policy, cost)
		writeRateLimitHeaders(w.Header(), d)

		if !d.Allowed {
			status := http.StatusTooManyRequests
			msg := "rate limit exceeded"
			if d.Source == limiter.SourceFailClosed {
				status = http.StatusServiceUnavailable
				msg = "rate limiter backend unavailable (fail-closed policy)"
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":       msg,
				"policy":      d.PolicyName,
				"algorithm":   d.Algorithm,
				"source":      d.Source,
				"retry_after": int(math.Ceil(d.RetryAfter.Seconds())),
			})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) extractKey(r *http.Request) string {
	if tenant := strings.TrimSpace(r.Header.Get("X-Tenant-ID")); tenant != "" {
		return "tenant:" + tenant
	}
	if apiKey := strings.TrimSpace(r.Header.Get("X-API-Key")); apiKey != "" {
		return "apikey:" + apiKey
	}
	if s.trustXFF {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			first := strings.TrimSpace(strings.Split(xff, ",")[0])
			if first != "" {
				return "ip:" + first
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	return "ip:" + host
}

func writeRateLimitHeaders(h http.Header, d limiter.Decision) {
	h.Set("RateLimit-Limit", strconv.Itoa(d.Limit))
	h.Set("RateLimit-Remaining", strconv.Itoa(d.Remaining))
	h.Set("RateLimit-Reset", strconv.Itoa(int(math.Ceil(d.ResetAfter.Seconds()))))
	h.Set("X-RateLimit-Source", string(d.Source))
	if !d.Allowed {
		retrySec := int(math.Ceil(d.RetryAfter.Seconds()))
		if retrySec < 1 {
			retrySec = 1
		}
		h.Set("Retry-After", strconv.Itoa(retrySec))
	}
}

type checkRequest struct {
	Key    string `json:"key"`
	Policy string `json:"policy"`
	Cost   int    `json:"cost"`
}

func (s *Server) handleCheck(w http.ResponseWriter, r *http.Request) {
	var req checkRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON payload", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.Key) == "" {
		http.Error(w, "key is required", http.StatusBadRequest)
		return
	}
	if req.Cost < 1 {
		req.Cost = 1
	}
	d := s.limiter.Check(r.Context(), req.Key, s.getPolicy(req.Policy), req.Cost)
	writeRateLimitHeaders(w.Header(), d)
	w.Header().Set("Content-Type", "application/json")
	status := http.StatusOK
	if !d.Allowed {
		if d.Source == limiter.SourceFailClosed {
			status = http.StatusServiceUnavailable
		} else {
			status = http.StatusTooManyRequests
		}
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(d)
}

func (s *Server) handlePutPolicy(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var p limiter.Policy
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		http.Error(w, "invalid JSON payload", http.StatusBadRequest)
		return
	}
	p.Name = name
	if err := s.SetPolicy(p); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(s.getPolicy(name))
}

func (s *Server) handleListPolicies(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	list := make([]limiter.Policy, 0, len(s.policies))
	for _, p := range s.policies {
		list = append(list, p)
	}
	s.mu.RUnlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"policies": list})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	st := s.limiter.Stats()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":       "ok",
		"circuit_open": st.CircuitOpen,
		"timestamp":    time.Now().UTC().Format(time.RFC3339),
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	st := s.limiter.Stats()
	cb := 0
	if st.CircuitOpen {
		cb = 1
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "# HELP ratelimit_decisions_total Total rate limiter decisions by backend source and outcome.\n")
	fmt.Fprintf(w, "# TYPE ratelimit_decisions_total counter\n")
	fmt.Fprintf(w, "ratelimit_decisions_total{source=\"redis\",outcome=\"allowed\"} %d\n", st.RedisAllowed)
	fmt.Fprintf(w, "ratelimit_decisions_total{source=\"redis\",outcome=\"denied\"} %d\n", st.RedisDenied)
	fmt.Fprintf(w, "ratelimit_decisions_total{source=\"local_fallback\",outcome=\"allowed\"} %d\n", st.FallbackAllowed)
	fmt.Fprintf(w, "ratelimit_decisions_total{source=\"local_fallback\",outcome=\"denied\"} %d\n", st.FallbackDenied)
	fmt.Fprintf(w, "ratelimit_decisions_total{source=\"fail_closed\",outcome=\"rejected\"} %d\n", st.FailClosedRejected)
	fmt.Fprintf(w, "# HELP ratelimit_redis_errors_total Total Redis backend errors.\n")
	fmt.Fprintf(w, "# TYPE ratelimit_redis_errors_total counter\n")
	fmt.Fprintf(w, "ratelimit_redis_errors_total %d\n", st.RedisErrors)
	fmt.Fprintf(w, "# HELP ratelimit_circuit_open Whether Redis circuit breaker is currently open.\n")
	fmt.Fprintf(w, "# TYPE ratelimit_circuit_open gauge\n")
	fmt.Fprintf(w, "ratelimit_circuit_open %d\n", cb)
	fmt.Fprintf(w, "# HELP ratelimit_redis_last_rtt_microseconds Last observed Redis evaluation round-trip time.\n")
	fmt.Fprintf(w, "# TYPE ratelimit_redis_last_rtt_microseconds gauge\n")
	fmt.Fprintf(w, "ratelimit_redis_last_rtt_microseconds %d\n", st.LastRedisRTTMicros)
}
