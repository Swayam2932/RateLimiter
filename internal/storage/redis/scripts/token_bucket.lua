-- KEYS[1] bucket key; ARGV: capacity, refill tokens/sec, requested cost, now_ms
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])

local values = redis.call('HMGET', key, 'tokens', 'updated_ms')
local tokens = tonumber(values[1])
local updated_ms = tonumber(values[2])
if not tokens then
  tokens = capacity
  updated_ms = now_ms
end

if now_ms > updated_ms then
  tokens = math.min(capacity, tokens + ((now_ms - updated_ms) / 1000) * refill_rate)
  updated_ms = now_ms
end

local allowed = 0
if tokens >= requested then
  allowed = 1
  tokens = tokens - requested
end

local remaining = math.floor(tokens)
local reset_at_ms = now_ms + ((capacity - tokens) / refill_rate) * 1000
local retry_after_ms = 0
if allowed == 0 then
  retry_after_ms = math.ceil(((requested - tokens) / refill_rate) * 1000)
end

redis.call('HSET', key, 'tokens', string.format('%.17g', tokens), 'updated_ms', string.format('%.0f', updated_ms))
redis.call('PEXPIRE', key, math.ceil((capacity / refill_rate) * 1000) + 60000)
return {allowed, remaining, capacity, math.floor(reset_at_ms), retry_after_ms}
