package limiter

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLocalGCRAExactBurstAndRecovery(t *testing.T) {
	now := time.Unix(1700000000, 0)
	l := NewLocalLimiter().WithClock(func() time.Time { return now })
	p, err := (Policy{
		Name:       "api",
		Algorithm:  AlgorithmGCRA,
		RatePerSec: 2, // 500ms emission interval
		Burst:      3,
	}).Validate()
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		d := l.Allow("tenant-a", p, 1)
		if !d.Allowed {
			t.Fatalf("request %d should be allowed: %+v", i, d)
		}
	}
	denied := l.Allow("tenant-a", p, 1)
	if denied.Allowed {
		t.Fatalf("4th burst request must be denied")
	}
	if denied.RetryAfter < 450*time.Millisecond {
		t.Fatalf("expected ~500ms RetryAfter, got %v", denied.RetryAfter)
	}

	now = now.Add(500 * time.Millisecond)
	if d := l.Allow("tenant-a", p, 1); !d.Allowed {
		t.Fatalf("request after 1 emission interval should be allowed: %+v", d)
	}
}

func TestLocalTokenBucketRefillAndCost(t *testing.T) {
	now := time.Unix(1700000000, 0)
	l := NewLocalLimiter().WithClock(func() time.Time { return now })
	p, err := (Policy{
		Name:       "bulk",
		Algorithm:  AlgorithmTokenBucket,
		RatePerSec: 5,
		Burst:      10,
	}).Validate()
	if err != nil {
		t.Fatal(err)
	}

	if d := l.Allow("k", p, 7); !d.Allowed || d.Remaining != 3 {
		t.Fatalf("expected allowed with 3 remaining, got %+v", d)
	}
	if d := l.Allow("k", p, 4); d.Allowed {
		t.Fatalf("expected denied when cost exceeds remaining tokens")
	}
	now = now.Add(400 * time.Millisecond) // +2 tokens => 5 tokens
	if d := l.Allow("k", p, 5); !d.Allowed {
		t.Fatalf("expected allowed after refill, got %+v", d)
	}
}

func TestLocalSlidingWindowBoundary(t *testing.T) {
	now := time.Unix(1700000000, 0)
	l := NewLocalLimiter().WithClock(func() time.Time { return now })
	p, err := (Policy{
		Name:       "win",
		Algorithm:  AlgorithmSlidingWindow,
		RatePerSec: 4,
		Burst:      4,
		Window:     time.Second,
	}).Validate()
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 4; i++ {
		if d := l.Allow("u1", p, 1); !d.Allowed {
			t.Fatalf("expected allow %d", i)
		}
	}
	if d := l.Allow("u1", p, 1); d.Allowed {
		t.Fatalf("expected deny on 5th request inside window")
	}
	now = now.Add(2 * time.Second)
	if d := l.Allow("u1", p, 1); !d.Allowed {
		t.Fatalf("expected allow after window rolled")
	}
}

func TestLocalConcurrentHammer(t *testing.T) {
	now := time.Unix(1700000000, 0)
	l := NewLocalLimiter().WithClock(func() time.Time { return now })
	p, _ := (Policy{
		Name:       "hammer",
		Algorithm:  AlgorithmGCRA,
		RatePerSec: 10,
		Burst:      50,
	}).Validate()

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if l.Allow("shared", p, 1).Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if got := allowed.Load(); got != 50 {
		t.Fatalf("expected exactly 50 allowed out of 640 concurrent calls, got %d", got)
	}
}

func TestLocalEvictStale(t *testing.T) {
	now := time.Unix(1700000000, 0)
	l := NewLocalLimiter().WithClock(func() time.Time { return now })
	p, _ := (Policy{Name: "e", Algorithm: AlgorithmGCRA, RatePerSec: 10, Burst: 10}).Validate()
	l.Allow("old", p, 1)
	now = now.Add(10 * time.Minute)
	l.Allow("fresh", p, 1)
	evicted := l.EvictStale(5 * time.Minute)
	if evicted != 1 {
		t.Fatalf("expected 1 evicted entry, got %d", evicted)
	}
}

func TestPolicyValidation(t *testing.T) {
	if _, err := (Policy{Name: "", RatePerSec: 1, Burst: 1}).Validate(); err == nil {
		t.Fatal("expected error for empty name")
	}
	if _, err := (Policy{Name: "x", Algorithm: "invalid", RatePerSec: 1, Burst: 1}).Validate(); err == nil {
		t.Fatal("expected error for invalid algorithm")
	}
	if _, err := (Policy{Name: "x", RatePerSec: 0, Burst: 1}).Validate(); err == nil {
		t.Fatal("expected error for zero rate")
	}
	if _, err := (Policy{Name: "x", RatePerSec: 1, Burst: 0}).Validate(); err == nil {
		t.Fatal("expected error for zero burst")
	}
}

func BenchmarkGCRAAllow(b *testing.B) {
	l := NewLocalLimiter()
	p, _ := (Policy{Name: "bench", Algorithm: AlgorithmGCRA, RatePerSec: 1e12, Burst: 1e9}).Validate()
	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("tenant-%d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.Allow(keys[i&63], p, 1)
	}
}

func BenchmarkTokenBucketAllow(b *testing.B) {
	l := NewLocalLimiter()
	p, _ := (Policy{Name: "bench", Algorithm: AlgorithmTokenBucket, RatePerSec: 1e12, Burst: 1e9}).Validate()
	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("tenant-%d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.Allow(keys[i&63], p, 1)
	}
}

func BenchmarkSlidingWindowAllow(b *testing.B) {
	l := NewLocalLimiter()
	p, _ := (Policy{Name: "bench", Algorithm: AlgorithmSlidingWindow, RatePerSec: 1e9, Burst: 1e9, Window: time.Second}).Validate()
	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprintf("tenant-%d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.Allow(keys[i&63], p, 1)
	}
}
