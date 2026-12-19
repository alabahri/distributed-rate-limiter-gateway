# distributed-rate-limiter-gateway

[![CI](https://github.com/alabahri/distributed-rate-limiter-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/alabahri/distributed-rate-limiter-gateway/actions/workflows/ci.yml)
![Go 1.23](https://img.shields.io/badge/Go-1.23-00ADD8?style=flat-square&logo=go&logoColor=white)
![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20external-2E7D32?style=flat-square)
![License MIT](https://img.shields.io/badge/license-MIT-blue?style=flat-square)

High-throughput API Gateway and sidecar distributed rate limiter written in **zero-dependency Go 1.23**. Enforces atomic multi-tenant quotas across replicas via embedded **Redis Lua scripts (`EVALSHA` + `TIME`)** using **GCRA**, **Token Bucket**, and **Sliding Window Log**, with a circuit-broken **64-shard `0 allocs/op` in-memory fallback** for Redis outages.

---

## Architecture

```mermaid
flowchart LR
    C[Client / API Consumer] --> GW[HTTP Reverse Proxy & /v1/check]
    GW --> KEY[Key Extractor: Tenant / API Key / IP]
    KEY --> HL[HybridLimiter + Circuit Breaker]
    HL -->|Healthy: EVALSHA| RC[Pooled RESP2 TCP Client]
    RC -->|Atomic Lua + TIME| R[(Redis 7)]
    RC -.->|NOSCRIPT Auto-Reload| R
    HL -->|Breaker Open & fail_open| LL[64-Shard Local Limiter]
    HL -->|Breaker Open & fail_closed| FC[503 Service Unavailable]
    HL --> HDR[IETF RateLimit-* & Retry-After Headers]
    HDR --> U[Upstream Service]
    GW --> MET[Prometheus /metrics & /healthz]
```

## Key Engineering Highlights

- **Clock-Skew Immune Atomic Enforcement:** All three embedded Redis Lua scripts (`gcra.lua`, `token_bucket.lua`, `sliding_window.lua`) read `redis.call('TIME')` on the Redis server so NTP drift across gateway replicas cannot grant free quota.
- **Zero-Dependency RESP2 Client:** Custom pooled TCP client supporting `PING`, `SCRIPT LOAD`, and `EVALSHA` with automatic single-retry reload on `NOSCRIPT` (handles `SCRIPT FLUSH` or primary failover transparently).
- **Per-Policy Blast-Radius Isolation:** Circuit breaker trips after consecutive Redis failures and enforces per-policy `fail_mode`:
  - `open`: degrades cleanly to a 64-shard FNV-1a in-memory limiter (`0 allocs/op` on hot path).
  - `closed`: fails closed with `503 Service Unavailable` for sensitive endpoints (auth, billing, mutations).
- **Hot Policy Reload & Sidecar Mode:** Update tenant/route rules live via `PUT /v1/policies/{name}` without restarting, or run without `UPSTREAM_URL` as a pure sidecar decision API (`POST /v1/check`).
- **Observability:** Structured JSON logs (`log/slog`) and Prometheus exposition at `GET /metrics` (`ratelimit_decisions_total`, `ratelimit_redis_errors_total`, `ratelimit_circuit_open`, `ratelimit_redis_last_rtt_microseconds`).

---

## Verified Benchmarks

Captured inside `golang:1.23-alpine` (`linux/amd64`, `Intel(R) Core(TM) i7-10750H CPU @ 2.60GHz`):

```text
BenchmarkGCRAAllow-12             12536672   104.4 ns/op   0 B/op   0 allocs/op
BenchmarkTokenBucketAllow-12      11456895   109.5 ns/op   0 B/op   0 allocs/op
BenchmarkSlidingWindowAllow-12     9492063   116.5 ns/op   0 B/op   0 allocs/op
```

Reproduce locally:

```bash
go vet ./...
go test -v -count=1 ./...
go test -bench=. -benchmem ./internal/limiter
CGO_ENABLED=0 go build -o bin/gateway ./cmd/gateway
```

---

## HTTP API Reference

| Method & Path | Purpose |
|---|---|
| `ANY /*` | Reverse proxy protected by `RateLimitMiddleware` (emits `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset`, `Retry-After`, `X-RateLimit-Source`). |
| `POST /v1/check` | Sidecar check API (`{"key":"tenant:acme","policy":"default","cost":1}`). Returns `200`, `429`, or `503`. |
| `PUT /v1/policies/{name}` | Hot-reload a named rate-limit policy (`algorithm`, `rate_per_sec`, `burst`, `window`, `fail_mode`). |
| `GET /v1/policies` | List all active policies. |
| `GET /metrics` | Prometheus text exposition metrics. |
| `GET /healthz` | Liveness probe & circuit breaker state. |

---

## Quickstart

```bash
# Run gateway + Redis 7 with Docker Compose
docker compose up --build

# Check a tenant quota via sidecar API
curl -s -X POST http://localhost:8080/v1/check \
  -H 'Content-Type: application/json' \
  -d '{"key":"tenant:acme","policy":"default","cost":1}'
```

### Live Redis Integration Tests (CI)

CI runs two jobs on `ubuntu-latest`:
1. `verify`: `go vet`, `go test -race -v ./...`, benchmarks, and static binary build.
2. `redis-integration`: Spins up `redis:7-alpine` and executes all 3 atomic Lua scripts under 20-way goroutine contention (`TEST_REDIS_ADDR=127.0.0.1:6379`).

---

## Design Decisions

See [ADR-001: Atomic Redis Lua (GCRA) with Sharded Local Fallback](docs/ADR-001-gcra-redis-lua-and-fallback.md).

## License

MIT — Copyright (c) 2026 Ala Bahri.
