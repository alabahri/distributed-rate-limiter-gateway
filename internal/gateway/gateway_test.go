package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alabahri/distributed-rate-limiter-gateway/internal/limiter"
	"github.com/alabahri/distributed-rate-limiter-gateway/internal/redisclient"
)

func TestGatewayProxyHeadersAndHotPolicyUpdate(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("upstream-ok"))
	}))
	defer upstream.Close()

	hl, err := limiter.NewHybridLimiter(nil, limiter.NewLocalLimiter(), limiter.HybridConfig{})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(hl, Config{
		UpstreamURL: upstream.URL,
		DefaultPolicy: limiter.Policy{
			Name:       "default",
			Algorithm:  limiter.AlgorithmGCRA,
			RatePerSec: 1,
			Burst:      2,
			FailMode:   limiter.FailOpen,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	for i := 0; i < 2; i++ {
		req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/items", nil)
		req.Header.Set("X-Tenant-ID", "acme")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("req %d expected 200, got %d", i, resp.StatusCode)
		}
		if resp.Header.Get("RateLimit-Limit") != "2" {
			t.Fatalf("missing RateLimit-Limit header")
		}
	}

	// 3rd request must return 429 with Retry-After header.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/items", nil)
	req.Header.Set("X-Tenant-ID", "acme")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429")
	}

	// Hot reload a new policy for VIP tenant.
	body, _ := json.Marshal(limiter.Policy{Algorithm: limiter.AlgorithmTokenBucket, RatePerSec: 100, Burst: 100})
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/policies/vip", bytes.NewReader(body))
	putResp, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT policy expected 200, got %d", putResp.StatusCode)
	}

	// Verify /v1/check with vip policy.
	chkBody, _ := json.Marshal(map[string]any{"key": "vip-1", "policy": "vip", "cost": 1})
	chkResp, err := http.Post(ts.URL+"/v1/check", "application/json", bytes.NewReader(chkBody))
	if err != nil {
		t.Fatal(err)
	}
	_ = chkResp.Body.Close()
	if chkResp.StatusCode != http.StatusOK {
		t.Fatalf("/v1/check expected 200, got %d", chkResp.StatusCode)
	}

	// Verify Prometheus metrics output.
	mResp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer mResp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(mResp.Body)
	if !strings.Contains(buf.String(), "ratelimit_decisions_total") {
		t.Fatalf("missing Prometheus counter in /metrics:\n%s", buf.String())
	}
}

func TestGatewayFailClosedCircuitBreaker(t *testing.T) {
	// Point to closed port to force Redis errors and circuit open.
	badRedis := redisclient.New("127.0.0.1:1", 20*time.Millisecond, 2)
	defer badRedis.Close()

	hl, err := limiter.NewHybridLimiter(badRedis, limiter.NewLocalLimiter(), limiter.HybridConfig{
		FailureThreshold: 1,
		OpenDuration:     10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(hl, Config{
		DefaultPolicy: limiter.Policy{
			Name:       "payments",
			Algorithm:  limiter.AlgorithmGCRA,
			RatePerSec: 10,
			Burst:      10,
			FailMode:   limiter.FailClosed,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	chkBody, _ := json.Marshal(map[string]any{"key": "payer-1", "policy": "payments"})
	resp, err := http.Post(ts.URL+"/v1/check", "application/json", bytes.NewReader(chkBody))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on fail-closed outage, got %d", resp.StatusCode)
	}
	if !hl.Stats().CircuitOpen {
		t.Fatal("expected circuit breaker to open after threshold failure")
	}
}
