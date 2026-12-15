#!/bin/sh
# One-shot init service: load the rate limiter library into Redis and print the
# settings part 3 asks for. Runs on every `docker compose up`; REPLACE makes it
# safe to repeat. Functions are stored in the AOF, so they survive restarts too.
set -eu

# The password comes from the REDISCLI_AUTH environment variable.
cli() { redis-cli -h redis "$@"; }

echo "Loading library from ratelimit.lua:"
cli -x FUNCTION LOAD REPLACE < /init/ratelimit.lua

echo
echo "Effective settings:"
cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy | paste - -

echo
echo "Smoke test, FCALL ratelimit_hit 1 rl:init-check 10 1000 -> allowed, hit, ms left:"
cli FCALL ratelimit_hit 1 rl:init-check 10 1000 | paste - - -
cli DEL rl:init-check > /dev/null
