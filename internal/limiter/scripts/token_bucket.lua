-- Atomic Token Bucket using Redis TIME (microseconds)
-- KEYS[1]: bucket hash key
-- ARGV[1]: refill_rate_per_sec
-- ARGV[2]: capacity (burst)
-- ARGV[3]: cost
-- Returns: {allowed (0|1), remaining, retry_after_ms, reset_after_ms}

redis.replicate_commands()

local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local time_res = redis.call('TIME')
local now_us = tonumber(time_res[1]) * 1000000 + tonumber(time_res[2])

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = capacity
local last_us = now_us

if data[1] and data[2] then
    tokens = tonumber(data[1])
    last_us = tonumber(data[2])
    if now_us > last_us then
        local elapsed_sec = (now_us - last_us) / 1000000.0
        tokens = math.min(capacity, tokens + elapsed_sec * rate)
    end
end

local allowed = 0
local retry_after_ms = 0
if tokens >= cost then
    tokens = tokens - cost
    allowed = 1
else
    local deficit = cost - tokens
    retry_after_ms = math.ceil((deficit / rate) * 1000.0)
end

local reset_after_ms = math.ceil(((capacity - tokens) / rate) * 1000.0)
if reset_after_ms < 1 then reset_after_ms = 1 end

redis.call('HSET', key, 'tokens', string.format('%.6f', tokens), 'ts', string.format('%.0f', now_us))
redis.call('PEXPIRE', key, math.max(1000, reset_after_ms * 2))

return {allowed, math.floor(tokens), retry_after_ms, reset_after_ms}
