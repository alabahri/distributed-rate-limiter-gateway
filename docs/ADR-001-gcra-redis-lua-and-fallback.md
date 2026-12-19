# ADR-001: Atomic Redis Lua (GCRA) with Sharded Local Fallback

- **Status:** Accepted
- **Date:** 2026-12-19

## Context
API gateways enforcing multi-tenant rate limits across horizontally scaled replicas face three recurring failure modes:
1. **Race conditions:** Read-modify-write loops (`GET` then `SET`) allow concurrent bursts to exceed quotas by up to `N` replicas.
2. **Client clock skew:** Relying on application node wall clocks causes nodes running behind NTP to grant free quota.
3. **Redis blast radius:** If Redis degrades or restarts, naive gateways either halt all traffic globally or drop all rate limiting silently.

## Decision
1. **Default to GCRA via embedded Redis Lua (`EVALSHA`):** GCRA tracks a single Theoretical Arrival Time (`tat`) scalar per key instead of storing per-request timestamps (unlike Sorted-Set sliding window logs), keeping memory strictly `O(1)` per tenant.
2. **Authoritative Redis `TIME` clock:** Every Lua script reads `redis.call('TIME')` inside the atomic execution context so gateway clock skew cannot bypass limits.
3. **Automatic `NOSCRIPT` recovery:** The zero-dependency RESP2 client handles `SCRIPT FLUSH` or primary failover transparently by issuing `SCRIPT LOAD` and retrying once.
4. **Circuit-broken fail-mode semantics:** After consecutive Redis failures, a circuit breaker trips and delegates to per-policy behavior:
   - `open`: falls back to a 64-shard in-memory limiter (preventing total downtime while maintaining local burst protection).
   - `closed`: returns `503 Service Unavailable` for sensitive endpoints (e.g., billing or auth mutations).

## Consequences
- **Pros:** Exact atomic enforcement across replicas, `O(1)` memory per key under GCRA, zero external Go module dependencies, graceful degradation during Redis incidents.
- **Cons:** During `fail_open` fallback, effective global ceiling becomes approximately `limit × replica_count` until Redis recovers. Sliding window log (`ZSET`) remains available for strict audit routes at `O(limit)` memory cost.
