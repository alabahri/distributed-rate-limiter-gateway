package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/alabahri/distributed-rate-limiter-gateway/internal/gateway"
	"github.com/alabahri/distributed-rate-limiter-gateway/internal/limiter"
	"github.com/alabahri/distributed-rate-limiter-gateway/internal/redisclient"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	port := envStr("PORT", "8080")
	redisAddr := os.Getenv("REDIS_ADDR")
	upstreamURL := os.Getenv("UPSTREAM_URL")
	alg := limiter.Algorithm(envStr("DEFAULT_ALGORITHM", string(limiter.AlgorithmGCRA)))
	failMode := limiter.FailMode(envStr("FAIL_MODE", string(limiter.FailOpen)))
	rate := envFloat("DEFAULT_RATE_PER_SEC", 50)
	burst := envInt("DEFAULT_BURST", 100)

	var rclient *redisclient.Client
	if redisAddr != "" {
		rclient = redisclient.New(redisAddr, 150*time.Millisecond, 32)
		defer rclient.Close()
	}

	local := limiter.NewLocalLimiter()
	hl, err := limiter.NewHybridLimiter(rclient, local, limiter.HybridConfig{
		FailureThreshold: 3,
		OpenDuration:     5 * time.Second,
		KeyPrefix:        envStr("REDIS_KEY_PREFIX", "rl"),
	})
	if err != nil {
		logger.Error("failed to initialize limiter", "error", err)
		os.Exit(1)
	}

	if rclient != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := hl.PreloadScripts(ctx); err != nil {
			logger.Warn("redis preload failed; starting in fallback mode", "error", err)
		}
		cancel()
	}

	srv, err := gateway.NewServer(hl, gateway.Config{
		UpstreamURL: upstreamURL,
		DefaultPolicy: limiter.Policy{
			Name:       "default",
			Algorithm:  alg,
			RatePerSec: rate,
			Burst:      burst,
			FailMode:   failMode,
		},
		TrustProxyXFF: os.Getenv("TRUST_PROXY_XFF") == "true",
	})
	if err != nil {
		logger.Error("failed to initialize gateway", "error", err)
		os.Exit(1)
	}

	httpServer := &http.Server{
		Addr:              ":" + port,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
	}

	evictStop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if n := local.EvictStale(5 * time.Minute); n > 0 {
					logger.Info("evicted stale limiter entries", "count", n)
				}
			case <-evictStop:
				return
			}
		}
	}()

	go func() {
		logger.Info("gateway listening", "port", port, "algorithm", alg, "redis", redisAddr != "")
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	close(evictStop)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	logger.Info("gateway shutdown complete")
}

func envStr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func envInt(k string, fallback int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envFloat(k string, fallback float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return fallback
}
