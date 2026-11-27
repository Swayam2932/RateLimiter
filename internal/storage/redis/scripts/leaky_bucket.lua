-- KEYS[1] bucket key; ARGV: capacity, leak units/sec, requested cost, now_ms
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local leak_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])

local values = redis.call('HMGET', key, 'level', 'updated_ms')
local level = tonumber(values[1])
local updated_ms = tonumber(values[2])
if not level then
  level = 0
  updated_ms = now_ms
end

if now_ms > updated_ms then
  level = math.max(0, level - ((now_ms - updated_ms) / 1000) * leak_rate)
  updated_ms = now_ms
end

local allowed = 0
if level + requested <= capacity then
  allowed = 1
  level = level + requested
end

local remaining = math.max(0, math.floor(capacity - level))
local reset_at_ms = now_ms + (level / leak_rate) * 1000
local retry_after_ms = 0
if allowed == 0 then
  retry_after_ms = math.ceil(((level + requested - capacity) / leak_rate) * 1000)
end

redis.call('HSET', key, 'level', string.format('%.17g', level), 'updated_ms', string.format('%.0f', updated_ms))
redis.call('PEXPIRE', key, math.ceil((capacity / leak_rate) * 1000) + 60000)
return {allowed, remaining, capacity, math.floor(reset_at_ms), retry_after_ms}
