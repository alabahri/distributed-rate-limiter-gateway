package limiter

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alabahri/distributed-rate-limiter-gateway/internal/redisclient"
)

// HybridConfig tunes Redis circuit-breaking and fallback degradation.
type HybridConfig struct {
	FailureThreshold int
	OpenDuration     time.Duration
	KeyPrefix        string
}

// HybridStats exposes lock-free telemetry snapshots for Prometheus /metrics.
type HybridStats struct {
	RedisAllowed       uint64
	RedisDenied        uint64
	RedisErrors        uint64
	FallbackAllowed    uint64
	FallbackDenied     uint64
	FailClosedRejected uint64
	CircuitOpen        bool
	LastRedisRTTMicros int64
}

// HybridLimiter executes atomic Lua scripts on Redis when healthy and degrades
// cleanly to a sharded in-memory limiter (fail-open) or rejects (fail-closed)
// when the circuit breaker trips.
type HybridLimiter struct {
	redis   *redisclient.Client
	local   *LocalLimiter
	scripts map[Algorithm]Script
	cfg     HybridConfig

	mu          sync.Mutex
	failures    int
	openUntil   time.Time
	seqCounter  atomic.Uint64
	redisAllow  atomic.Uint64
	redisDeny   atomic.Uint64
	redisErr    atomic.Uint64
	fbAllow     atomic.Uint64
	fbDeny      atomic.Uint64
	fcReject    atomic.Uint64
	lastRTTUs   atomic.Int64
	circuitOpen atomic.Bool
}

// NewHybridLimiter creates a HybridLimiter. Passing a nil redis client runs in
// standalone local-only mode.
func NewHybridLimiter(redis *redisclient.Client, local *LocalLimiter, cfg HybridConfig) (*HybridLimiter, error) {
	scripts, err := LoadScripts()
	if err != nil {
		return nil, err
	}
	if local == nil {
		local = NewLocalLimiter()
	}
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 3
	}
	if cfg.OpenDuration <= 0 {
		cfg.OpenDuration = 5 * time.Second
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "rl"
	}
	return &HybridLimiter{
		redis:   redis,
		local:   local,
		scripts: scripts,
		cfg:     cfg,
	}, nil
}

// PreloadScripts eagerly uploads all embedded Lua scripts to Redis.
func (h *HybridLimiter) PreloadScripts(ctx context.Context) error {
	if h.redis == nil {
		return nil
	}
	for _, s := range h.scripts {
		if _, err := h.redis.LoadScript(ctx, s.Name, s.Source); err != nil {
			return err
		}
	}
	return nil
}

func (h *HybridLimiter) isCircuitOpen() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.openUntil.IsZero() {
		return false
	}
	if time.Now().After(h.openUntil) {
		// Half-open: allow probe request.
		h.openUntil = time.Time{}
		h.circuitOpen.Store(false)
		return false
	}
	return true
}

func (h *HybridLimiter) recordSuccess() {
	h.mu.Lock()
	h.failures = 0
	h.openUntil = time.Time{}
	h.circuitOpen.Store(false)
	h.mu.Unlock()
}

func (h *HybridLimiter) recordFailure() {
	h.redisErr.Add(1)
	h.mu.Lock()
	h.failures++
	if h.failures >= h.cfg.FailureThreshold {
		h.openUntil = time.Now().Add(h.cfg.OpenDuration)
		h.circuitOpen.Store(true)
	}
	h.mu.Unlock()
}

// Check evaluates a rate-limit request for key under policy.
func (h *HybridLimiter) Check(ctx context.Context, key string, policy Policy, cost int) Decision {
	if cost < 1 {
		cost = 1
	}
	if h.redis != nil && !h.isCircuitOpen() {
		start := time.Now()
		d, err := h.checkRedis(ctx, key, policy, cost)
		h.lastRTTUs.Store(time.Since(start).Microseconds())
		if err == nil {
			h.recordSuccess()
			if d.Allowed {
				h.redisAllow.Add(1)
			} else {
				h.redisDeny.Add(1)
			}
			return d
		}
		h.recordFailure()
	}

	if policy.FailMode == FailClosed {
		h.fcReject.Add(1)
		return Decision{
			Allowed:    false,
			Limit:      policy.Burst,
			Remaining:  0,
			RetryAfter: time.Second,
			ResetAfter: time.Second,
			PolicyName: policy.Name,
			Algorithm:  policy.Algorithm,
			Source:     SourceFailClosed,
		}
	}

	d := h.local.Allow(key, policy, cost)
	if d.Allowed {
		h.fbAllow.Add(1)
	} else {
		h.fbDeny.Add(1)
	}
	return d
}

func (h *HybridLimiter) checkRedis(ctx context.Context, key string, p Policy, cost int) (Decision, error) {
	script, ok := h.scripts[p.Algorithm]
	if !ok {
		return Decision{}, fmt.Errorf("missing script for algorithm %q", p.Algorithm)
	}
	fullKey := fmt.Sprintf("%s:%s:%s:%s", h.cfg.KeyPrefix, p.Algorithm, p.Name, key)
	var args []string
	switch p.Algorithm {
	case AlgorithmGCRA:
		emissionUs := 1e6 / p.RatePerSec
		args = []string{
			strconv.FormatFloat(emissionUs, 'f', 2, 64),
			strconv.Itoa(p.Burst),
			strconv.Itoa(cost),
		}
	case AlgorithmTokenBucket:
		args = []string{
			strconv.FormatFloat(p.RatePerSec, 'f', 4, 64),
			strconv.Itoa(p.Burst),
			strconv.Itoa(cost),
		}
	case AlgorithmSlidingWindow:
		seq := h.seqCounter.Add(1)
		member := strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.FormatUint(seq, 36)
		args = []string{
			strconv.FormatInt(p.Window.Milliseconds(), 10),
			strconv.Itoa(p.Burst),
			strconv.Itoa(cost),
			member,
		}
	}

	res, err := h.redis.EvalScript(ctx, script.Name, script.Source, []string{fullKey}, args)
	if err != nil {
		return Decision{}, err
	}
	if len(res) < 4 {
		return Decision{}, fmt.Errorf("unexpected lua result len %d", len(res))
	}

	return Decision{
		Allowed:    res[0] == 1,
		Limit:      p.Burst,
		Remaining:  int(res[1]),
		RetryAfter: time.Duration(res[2]) * time.Millisecond,
		ResetAfter: time.Duration(res[3]) * time.Millisecond,
		PolicyName: p.Name,
		Algorithm:  p.Algorithm,
		Source:     SourceRedis,
	}, nil
}

// Stats returns a point-in-time snapshot of limiter counters.
func (h *HybridLimiter) Stats() HybridStats {
	return HybridStats{
		RedisAllowed:       h.redisAllow.Load(),
		RedisDenied:        h.redisDeny.Load(),
		RedisErrors:        h.redisErr.Load(),
		FallbackAllowed:    h.fbAllow.Load(),
		FallbackDenied:     h.fbDeny.Load(),
		FailClosedRejected: h.fcReject.Load(),
		CircuitOpen:        h.circuitOpen.Load(),
		LastRedisRTTMicros: h.lastRTTUs.Load(),
	}
}
