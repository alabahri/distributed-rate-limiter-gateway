package limiter

import (
	"sync"
	"time"
)

const shardCount = 64

type gcraEntry struct {
	tatNs      int64
	lastSeenNs int64
}

type tbEntry struct {
	tokens     float64
	lastRefill int64
	lastSeenNs int64
}

type swEntry struct {
	prevCount  int
	currCount  int
	currStart  int64
	lastSeenNs int64
}

type localShard struct {
	mu   sync.Mutex
	gcra map[string]gcraEntry
	tb   map[string]tbEntry
	sw   map[string]swEntry
}

// LocalLimiter provides a 64-shard, low-contention in-memory rate limiter
// supporting GCRA, Token Bucket, and Sliding Window Counter algorithms.
type LocalLimiter struct {
	shards [shardCount]localShard
	nowFn  func() time.Time
}

// NewLocalLimiter constructs a sharded LocalLimiter using wall clock time.
func NewLocalLimiter() *LocalLimiter {
	l := &LocalLimiter{nowFn: time.Now}
	for i := range l.shards {
		l.shards[i].gcra = make(map[string]gcraEntry, 64)
		l.shards[i].tb = make(map[string]tbEntry, 64)
		l.shards[i].sw = make(map[string]swEntry, 64)
	}
	return l
}

// WithClock overrides the clock function (intended for deterministic tests).
func (l *LocalLimiter) WithClock(nowFn func() time.Time) *LocalLimiter {
	l.nowFn = nowFn
	return l
}

func fnv1a64(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func (l *LocalLimiter) shardFor(key string) *localShard {
	return &l.shards[fnv1a64(key)&(shardCount-1)]
}

// Allow evaluates key against policy with the given request cost.
func (l *LocalLimiter) Allow(key string, policy Policy, cost int) Decision {
	if cost < 1 {
		cost = 1
	}
	nowNs := l.nowFn().UnixNano()
	switch policy.Algorithm {
	case AlgorithmTokenBucket:
		return l.allowTokenBucket(key, policy, cost, nowNs)
	case AlgorithmSlidingWindow:
		return l.allowSlidingWindow(key, policy, cost, nowNs)
	default:
		return l.allowGCRA(key, policy, cost, nowNs)
	}
}

func (l *LocalLimiter) allowGCRA(key string, p Policy, cost int, nowNs int64) Decision {
	emissionNs := int64(float64(time.Second) / p.RatePerSec)
	if emissionNs < 1 {
		emissionNs = 1
	}
	tolerance := emissionNs * int64(p.Burst)
	increment := emissionNs * int64(cost)

	sh := l.shardFor(key)
	sh.mu.Lock()
	e := sh.gcra[key]
	tat := e.tatNs
	if tat < nowNs {
		tat = nowNs
	}
	newTAT := tat + increment
	allowAt := newTAT - tolerance
	diff := nowNs - allowAt

	if diff < 0 {
		retryAfter := time.Duration(-diff)
		resetAfter := time.Duration(tat - nowNs)
		if resetAfter < 0 {
			resetAfter = 0
		}
		e.lastSeenNs = nowNs
		sh.gcra[key] = e
		sh.mu.Unlock()
		return Decision{
			Allowed:    false,
			Limit:      p.Burst,
			Remaining:  0,
			RetryAfter: retryAfter,
			ResetAfter: resetAfter,
			PolicyName: p.Name,
			Algorithm:  AlgorithmGCRA,
			Source:     SourceLocalFallback,
		}
	}

	e.tatNs = newTAT
	e.lastSeenNs = nowNs
	sh.gcra[key] = e
	sh.mu.Unlock()

	remaining := int(diff / emissionNs)
	if remaining < 0 {
		remaining = 0
	}
	return Decision{
		Allowed:    true,
		Limit:      p.Burst,
		Remaining:  remaining,
		ResetAfter: time.Duration(newTAT - nowNs),
		PolicyName: p.Name,
		Algorithm:  AlgorithmGCRA,
		Source:     SourceLocalFallback,
	}
}

func (l *LocalLimiter) allowTokenBucket(key string, p Policy, cost int, nowNs int64) Decision {
	capacity := float64(p.Burst)
	sh := l.shardFor(key)
	sh.mu.Lock()
	e, ok := sh.tb[key]
	if !ok {
		e = tbEntry{tokens: capacity, lastRefill: nowNs, lastSeenNs: nowNs}
	} else if nowNs > e.lastRefill {
		elapsed := float64(nowNs-e.lastRefill) / float64(time.Second)
		e.tokens += elapsed * p.RatePerSec
		if e.tokens > capacity {
			e.tokens = capacity
		}
		e.lastRefill = nowNs
	}

	allowed := false
	var retryAfter time.Duration
	if e.tokens >= float64(cost) {
		e.tokens -= float64(cost)
		allowed = true
	} else {
		deficit := float64(cost) - e.tokens
		retryAfter = time.Duration((deficit / p.RatePerSec) * float64(time.Second))
	}
	remaining := int(e.tokens)
	resetAfter := time.Duration(((capacity - e.tokens) / p.RatePerSec) * float64(time.Second))
	e.lastSeenNs = nowNs
	sh.tb[key] = e
	sh.mu.Unlock()

	return Decision{
		Allowed:    allowed,
		Limit:      p.Burst,
		Remaining:  remaining,
		RetryAfter: retryAfter,
		ResetAfter: resetAfter,
		PolicyName: p.Name,
		Algorithm:  AlgorithmTokenBucket,
		Source:     SourceLocalFallback,
	}
}

func (l *LocalLimiter) allowSlidingWindow(key string, p Policy, cost int, nowNs int64) Decision {
	windowNs := int64(p.Window)
	if windowNs < int64(time.Millisecond) {
		windowNs = int64(time.Millisecond)
	}
	bucketStart := (nowNs / windowNs) * windowNs

	sh := l.shardFor(key)
	sh.mu.Lock()
	e, ok := sh.sw[key]
	if !ok {
		e = swEntry{currStart: bucketStart}
	} else if bucketStart > e.currStart {
		if bucketStart-e.currStart >= 2*windowNs {
			e.prevCount = 0
		} else {
			e.prevCount = e.currCount
		}
		e.currCount = 0
		e.currStart = bucketStart
	}

	elapsedRatio := float64(nowNs-e.currStart) / float64(windowNs)
	if elapsedRatio < 0 {
		elapsedRatio = 0
	} else if elapsedRatio > 1 {
		elapsedRatio = 1
	}
	estimated := float64(e.prevCount)*(1.0-elapsedRatio) + float64(e.currCount)

	if estimated+float64(cost) > float64(p.Burst) {
		resetAfter := time.Duration((e.currStart + windowNs) - nowNs)
		if resetAfter < time.Millisecond {
			resetAfter = time.Millisecond
		}
		e.lastSeenNs = nowNs
		sh.sw[key] = e
		sh.mu.Unlock()
		return Decision{
			Allowed:    false,
			Limit:      p.Burst,
			Remaining:  0,
			RetryAfter: resetAfter,
			ResetAfter: resetAfter,
			PolicyName: p.Name,
			Algorithm:  AlgorithmSlidingWindow,
			Source:     SourceLocalFallback,
		}
	}

	e.currCount += cost
	e.lastSeenNs = nowNs
	sh.sw[key] = e
	sh.mu.Unlock()

	rem := int(float64(p.Burst) - (estimated + float64(cost)))
	if rem < 0 {
		rem = 0
	}
	return Decision{
		Allowed:    true,
		Limit:      p.Burst,
		Remaining:  rem,
		ResetAfter: time.Duration((e.currStart + windowNs) - nowNs),
		PolicyName: p.Name,
		Algorithm:  AlgorithmSlidingWindow,
		Source:     SourceLocalFallback,
	}
}

// EvictStale removes keys idle longer than maxIdle and returns the count evicted.
func (l *LocalLimiter) EvictStale(maxIdle time.Duration) int {
	cutoff := l.nowFn().UnixNano() - int64(maxIdle)
	evicted := 0
	for i := range l.shards {
		sh := &l.shards[i]
		sh.mu.Lock()
		for k, v := range sh.gcra {
			if v.lastSeenNs < cutoff {
				delete(sh.gcra, k)
				evicted++
			}
		}
		for k, v := range sh.tb {
			if v.lastSeenNs < cutoff {
				delete(sh.tb, k)
				evicted++
			}
		}
		for k, v := range sh.sw {
			if v.lastSeenNs < cutoff {
				delete(sh.sw, k)
				evicted++
			}
		}
		sh.mu.Unlock()
	}
	return evicted
}
