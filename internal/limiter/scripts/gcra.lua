-- Atomic Generic Cell Rate Algorithm (GCRA) using Redis TIME (microseconds)
-- Prevents client clock skew from bypassing limits.
-- KEYS[1]: rate limit key
-- ARGV[1]: emission_interval_us (1e6 / rate_per_sec)
-- ARGV[2]: burst_capacity (integer >= 1)
-- ARGV[3]: cost (integer >= 1)
-- Returns: {allowed (0|1), remaining, retry_after_ms, reset_after_ms}

redis.replicate_commands()

local key = KEYS[1]
local emission_us = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local time_res = redis.call('TIME')
local now_us = tonumber(time_res[1]) * 1000000 + tonumber(time_res[2])

local delay_variation_tolerance = emission_us * burst
local increment = emission_us * cost

local tat_raw = redis.call('GET', key)
local tat = now_us
if tat_raw then
    local stored = tonumber(tat_raw)
    if stored > now_us then
        tat = stored
    end
end

local new_tat = tat + increment
local allow_at = new_tat - delay_variation_tolerance
local diff = now_us - allow_at

if diff < 0 then
    local retry_after_ms = math.ceil((-diff) / 1000.0)
    local reset_after_ms = math.ceil((tat - now_us) / 1000.0)
    if reset_after_ms < 0 then reset_after_ms = 0 end
    return {0, 0, retry_after_ms, reset_after_ms}
end

local ttl_ms = math.ceil((new_tat - now_us) / 1000.0)
if ttl_ms < 1 then ttl_ms = 1 end
redis.call('SET', key, string.format('%.0f', new_tat), 'PX', ttl_ms)

local remaining = math.floor(diff / emission_us)
if remaining < 0 then remaining = 0 end
local reset_after_ms = math.ceil((new_tat - now_us) / 1000.0)
if reset_after_ms < 0 then reset_after_ms = 0 end

return {1, remaining, 0, reset_after_ms}
