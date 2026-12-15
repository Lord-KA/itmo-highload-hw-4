#!lua name=ratelimit

-- Fixed-window rate limiter where the key's TTL is the window ("design B").
-- The first hit creates the counter and starts its TTL; when the TTL runs out
-- the key disappears and the next hit opens a new window.
--
-- Call:    FCALL ratelimit_hit 1 <key> <limit> <window_ms>
--          e.g. FCALL ratelimit_hit 1 rl:user:42 10 1000
-- Returns: {allowed (1 or 0), hit number in this window, ms until the window resets}
--
-- Redis runs a function atomically: no other command runs between the INCR
-- and the PEXPIRE, so a key can never be left without a TTL.

local function hit(keys, args)
  local key = keys[1]
  local limit = tonumber(args[1])
  local window_ms = tonumber(args[2])
  if not key or not limit or not window_ms then
    return redis.error_reply('usage: FCALL ratelimit_hit 1 <key> <limit> <window_ms>')
  end

  local hits = redis.call('INCR', key)
  if hits == 1 then
    -- First hit of a new window: start the TTL. Later hits don't touch it,
    -- so rejected requests can't extend the window.
    redis.call('PEXPIRE', key, window_ms)
  end

  local allowed = 0
  if hits <= limit then
    allowed = 1
  end
  -- Remaining TTL, e.g. for an HTTP Retry-After header.
  local reset_ms = redis.call('PTTL', key)
  return {allowed, hits, reset_ms}
end

redis.register_function('ratelimit_hit', hit)
