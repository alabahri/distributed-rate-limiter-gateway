-- Atomic Sliding Window Log using Redis Sorted Set and TIME (microseconds)
-- KEYS[1]: sorted set key
-- ARGV[1]: window_ms
-- ARGV[2]: limit
-- ARGV[3]: cost
-- ARGV[4]: unique request member prefix
-- Returns: {allowed (0|1), remaining, retry_after_ms, reset_after_ms}

redis.replicate_commands()

local key = KEYS[1]
local window_ms = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local member_prefix = ARGV[4]

local time_res = redis.call('TIME')
local now_ms = tonumber(time_res[1]) * 1000 + math.floor(tonumber(time_res[2]) / 1000)
local cutoff = now_ms - window_ms

redis.call('ZREMRANGEBYSCORE', key, '-inf', cutoff)
local count = redis.call('ZCARD', key)

if count + cost > limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local retry_after_ms = window_ms
    if #oldest == 2 then
        local oldest_ms = tonumber(oldest[2])
        retry_after_ms = math.max(1, (oldest_ms + window_ms) - now_ms)
    end
    return {0, 0, retry_after_ms, retry_after_ms}
end

for i = 1, cost do
    redis.call('ZADD', key, now_ms, member_prefix .. ':' .. tostring(i))
end
redis.call('PEXPIRE', key, window_ms + 1000)

local remaining = limit - (count + cost)
if remaining < 0 then remaining = 0 end

return {1, remaining, 0, window_ms}
