-- KEYS[1] counter key; ARGV: limit, window_seconds, requested cost, now_ms
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2]) * 1000
local requested = tonumber(ARGV[3])
local now_ms = tonumber(ARGV[4])
local window_index = math.floor(now_ms / window_ms)
local window_start = window_index * window_ms

local values = redis.call('HMGET', key, 'window_index', 'current_count', 'previous_count')
local stored_index = tonumber(values[1])
local current_count = tonumber(values[2]) or 0
local previous_count = tonumber(values[3]) or 0
if not stored_index then
  stored_index = window_index
elseif window_index > stored_index then
  if window_index == stored_index + 1 then
    previous_count = current_count
  else
    previous_count = 0
  end
  current_count = 0
  stored_index = window_index
end

local elapsed_fraction = (now_ms - window_start) / window_ms
local estimated = previous_count * (1 - elapsed_fraction) + current_count
local allowed = 0
if estimated + requested <= limit then
  allowed = 1
  current_count = current_count + requested
end
local used = estimated
if allowed == 1 then used = used + requested end
local remaining = math.max(0, math.floor(limit - used))
local reset_at_ms = window_start + window_ms
local retry_after_ms = 0
if allowed == 0 then
  local elapsed_ms = now_ms - window_start
  local boundary_wait = window_ms - elapsed_ms
  local wait_ms = boundary_wait
  if previous_count > 0 then
    local current_wait = math.floor(((estimated + requested - limit) / previous_count) * window_ms + 0.999999)
    if current_wait <= boundary_wait then
      wait_ms = current_wait
    elseif current_count > 0 and current_count + requested > limit then
      local extra = math.floor(((current_count + requested - limit) / current_count) * window_ms + 0.999999)
      wait_ms = wait_ms + extra
    end
  elseif current_count > 0 and current_count + requested > limit then
    local extra = math.floor(((current_count + requested - limit) / current_count) * window_ms + 0.999999)
    wait_ms = wait_ms + extra
  end
  retry_after_ms = math.max(1, wait_ms)
  reset_at_ms = now_ms + retry_after_ms
end

redis.call('HSET', key,
  'window_index', string.format('%.0f', stored_index),
  'current_count', string.format('%.0f', current_count),
  'previous_count', string.format('%.0f', previous_count))
redis.call('PEXPIRE', key, window_ms * 3)
return {allowed, remaining, limit, reset_at_ms, retry_after_ms}
