package limiter

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alabahri/distributed-rate-limiter-gateway/internal/redisclient"
)

func TestRedisLuaScriptsIntegration(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set; skipping live Redis Lua integration test")
	}

	rc := redisclient.New(addr, time.Second, 16)
	defer rc.Close()

	ctx := context.Background()
	if err := rc.Ping(ctx); err != nil {
		t.Fatalf("failed to connect to Redis at %s: %v", addr, err)
	}

	hl, err := NewHybridLimiter(rc, NewLocalLimiter(), HybridConfig{
		FailureThreshold: 3,
		OpenDuration:     2 * time.Second,
		KeyPrefix:        fmt.Sprintf("test:%d", time.Now().UnixNano()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := hl.PreloadScripts(ctx); err != nil {
		t.Fatalf("PreloadScripts failed: %v", err)
	}

	for _, alg := range []Algorithm{AlgorithmGCRA, AlgorithmTokenBucket, AlgorithmSlidingWindow} {
		t.Run(string(alg), func(t *testing.T) {
			p, _ := (Policy{
				Name:       string(alg),
				Algorithm:  alg,
				RatePerSec: 1,
				Burst:      10,
				Window:     10 * time.Second,
				FailMode:   FailClosed,
			}).Validate()

			key := fmt.Sprintf("conc-%s-%d", alg, time.Now().UnixNano())
			var allowed atomic.Int64
			var wg sync.WaitGroup
			for g := 0; g < 20; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					d := hl.Check(ctx, key, p, 1)
					if d.Source != SourceRedis {
						t.Errorf("expected redis source, got %s", d.Source)
					}
					if d.Allowed {
						allowed.Add(1)
					}
				}()
			}
			wg.Wait()
			if got := allowed.Load(); got != 10 {
				t.Fatalf("%s expected exactly 10 allowed under 20-way race, got %d", alg, got)
			}
		})
	}
}
