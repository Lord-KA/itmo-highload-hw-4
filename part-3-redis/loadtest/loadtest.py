"""Load test for the Redis fixed-window rate limiter (HW4 part 3).

Every simulated request is one call of the Lua function `ratelimit_hit`
(redis/ratelimit.lua), the same call an app server would make before handling
a request. Users are picked from a Zipf distribution: user 1 is the hottest,
so the first few users blow through the limit while the long tail stays under it.

The defaults run 30 s of 5 s windows with Redis capped at 4 MB for the run:
~15% of requests rejected, and the counters don't all fit, so Redis evicts.

Examples:
  python loadtest.py                      # defaults: limiting plus evictions
  python loadtest.py --maxmemory none --users 1000 --zipf 1.1 --limit 10 --window-ms 1000 --duration 20
                                          # 1 s windows, redis.conf's cap: limiting only
"""

import argparse
import asyncio
import itertools
import os
import random
import secrets
import time
from collections import Counter, defaultdict
from dataclasses import dataclass

import redis.asyncio as aioredis

FUNCTION = "ratelimit_hit"


@dataclass(slots=True)
class Reply:
    t: float  # seconds since the start, when the reply arrived
    user: int
    allowed: bool
    hit: int  # the request's number inside its window (the INCR result)
    latency_ms: float


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description=__doc__.splitlines()[0], formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    p.add_argument("--users", type=int, default=1_000_000, help="distinct users")
    p.add_argument("--zipf", type=float, default=0.8, help="popularity skew, 0 = uniform")
    p.add_argument("--limit", type=int, default=3, help="allowed requests per window")
    p.add_argument("--window-ms", type=int, default=5000, help="window length in ms")
    p.add_argument("--duration", type=float, default=30, help="test length in seconds")
    p.add_argument("--concurrency", type=int, default=50, help="parallel clients")
    p.add_argument("--seed", type=int, help="random seed for a repeatable user sequence; unset = new each run")
    p.add_argument(
        "--maxmemory",
        default="4mb",
        help="Redis memory cap for this run only, restored afterwards; 'none' keeps redis.conf's value",
    )
    args = p.parse_args()
    if args.maxmemory.lower() == "none":
        args.maxmemory = None
    return args


def percentile(sorted_values: list[float], p: float) -> float:
    return sorted_values[min(len(sorted_values) - 1, int(p / 100 * len(sorted_values)))]


def fmt_bytes(n: int) -> str:
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


async def run_load(
    r: aioredis.Redis, args: argparse.Namespace, run_id: str, evicted_before: int
) -> tuple[list[Reply], float]:
    users = range(1, args.users + 1)
    # User of rank k gets weight 1/k^s; cumulative weights make each pick O(log n).
    cum_weights = list(itertools.accumulate(rank ** -args.zipf for rank in users))
    rng = random.Random(args.seed)
    replies: list[Reply] = []
    start = time.perf_counter()
    stop_at = start + args.duration

    async def client() -> None:
        # One simulated client: sends a request, waits for the answer, repeats.
        while time.perf_counter() < stop_at:
            user = rng.choices(users, cum_weights=cum_weights)[0]
            # The run id keeps counters left over from a previous run (alive
            # for up to one window) out of this run's numbers.
            key = f"rl:{run_id}:user:{user}"
            sent = time.perf_counter()
            allowed, hit, _reset_ms = await r.fcall(FUNCTION, 1, key, args.limit, args.window_ms)
            now = time.perf_counter()
            replies.append(Reply(now - start, user, allowed == 1, hit, (now - sent) * 1000))

    async def reporter() -> None:
        # Once a second: what happened during the last second.
        print(
            f"{'t':>4} {'requests':>9} {'allowed':>8} {'rejected':>9} {'p50 ms':>7} {'p99 ms':>7}"
            f" {'keys':>7} {'memory':>7} {'evicted':>8}"
        )
        seen, evicted_total = 0, evicted_before
        for second in itertools.count(1):
            await asyncio.sleep(start + second - time.perf_counter())
            batch, seen = replies[seen:], len(replies)
            if not batch:
                continue
            allowed = sum(rep.allowed for rep in batch)
            lat = sorted(rep.latency_ms for rep in batch)
            info = await r.info("stats", "memory", "keyspace")
            # Live counters: each disappears one window after its first hit, or earlier if evicted.
            keys = info.get("db0", {}).get("keys", 0)
            evicted = info["evicted_keys"] - evicted_total  # evictions during this second
            evicted_total = info["evicted_keys"]
            print(
                f"{second:>3}s {len(batch):>9,} {allowed:>8,} {len(batch) - allowed:>9,}"
                f" {percentile(lat, 50):>7.2f} {percentile(lat, 99):>7.2f}"
                f" {keys:>7,} {info['used_memory_human']:>7} {evicted:>8,}"
            )

    reporting = asyncio.create_task(reporter())
    await asyncio.gather(*(client() for _ in range(args.concurrency)))
    reporting.cancel()
    return replies, time.perf_counter() - start


@dataclass
class Checks:
    per_user: dict[int, Counter]  # user -> {hit number: how many replies had it}
    bad_users: int  # users whose hit numbers show a lost or duplicated INCR
    wrong_answers: int  # replies whose allow/deny disagrees with their hit number
    early_resets: int  # windows that opened before the previous one could have expired
    early_reset_users: int


def check_counts(replies: list[Reply], limit: int, window_ms: int) -> Checks:
    per_user: dict[int, Counter] = defaultdict(Counter)
    window_opens: dict[int, list[tuple[float, float]]] = defaultdict(list)  # user -> [(sent, replied)]
    for rep in replies:
        per_user[rep.user][rep.hit] += 1
        if rep.hit == 1:
            window_opens[rep.user].append((rep.t - rep.latency_ms / 1000, rep.t))

    # Every INCR counted exactly once: inside one window the hit numbers a user
    # gets back are exactly 1, 2, 3, ..., each once. So over all of a user's
    # windows, hit number k can never come back more often than k - 1. If two
    # concurrent requests ever got the same number (a lost update), it would.
    bad_users = sum(
        any(hits[k] > hits[k - 1] for k in range(2, max(hits) + 1)) for hits in per_user.values()
    )
    # The function's allow/deny answer must agree with the hit number it returned.
    wrong_answers = sum(rep.allowed != (rep.hit <= limit) for rep in replies)

    # Early resets: a window can only end by its TTL, window_ms after it opened.
    # Window A opened on the server somewhere between A's send and reply, and
    # likewise B. If even B's reply came less than window_ms after A's send, B
    # opened while A's counter should still have existed: it was evicted.
    early_resets = early_reset_users = 0
    for opens in window_opens.values():
        opens.sort()
        early = sum(
            b_replied - a_sent < window_ms / 1000
            for (a_sent, _), (_, b_replied) in itertools.pairwise(opens)
        )
        early_resets += early
        early_reset_users += early > 0
    return Checks(per_user, bad_users, wrong_answers, early_resets, early_reset_users)


def report(args, replies, elapsed, checks: Checks, before, after) -> None:
    per_user = checks.per_user
    allowed = sum(rep.allowed for rep in replies)
    total = len(replies)
    lat = sorted(rep.latency_ms for rep in replies)

    print("\n== Totals ==")
    print(f"  requests  {total:>10,}   ({total / elapsed:,.0f} per second over {elapsed:.1f} s)")
    print(f"  allowed   {allowed:>10,}   ({allowed / total:.1%})")
    print(f"  rejected  {total - allowed:>10,}   ({(total - allowed) / total:.1%})")
    print(
        f"  latency   p50 {percentile(lat, 50):.2f} ms   p95 {percentile(lat, 95):.2f} ms"
        f"   p99 {percentile(lat, 99):.2f} ms   max {lat[-1]:.2f} ms"
    )

    windows = sum(hits[1] for hits in per_user.values())
    max_hit = max(max(hits) for hits in per_user.values())
    print("\n== Correctness ==")
    print(f"  users seen                      {len(per_user):,} of {args.users:,}")
    print(f"  windows opened                  {windows:,}")
    print(f"  most hits in one window         {max_hit:,}")
    print(f"  most allowed in one window      {min(max_hit, args.limit)}   (limit {args.limit})")
    print(f"  users with lost/duplicate hits  {checks.bad_users}")
    print(f"  wrong allow/deny answers        {checks.wrong_answers}")
    print(
        f"  windows reset early (evicted)   {checks.early_resets:,}"
        f"   (users affected {checks.early_reset_users:,})"
    )

    print("\n== Users by popularity rank ==")
    print(f"  {'user':>5} {'requests':>9} {'req/s':>8} {'allowed':>8} {'allowed/s':>9} {'rejected':>9} {'windows':>8}")
    for user in (u for u in (1, 2, 3, 4, 5, 10, 50, 100, 500, 1000, 10000) if u <= args.users):
        hits = per_user.get(user, Counter())
        req = sum(hits.values())
        ok = sum(n for k, n in hits.items() if k <= args.limit)
        print(
            f"  {user:>5} {req:>9,} {req / elapsed:>8.1f} {ok:>8,} {ok / elapsed:>9.1f}"
            f" {req - ok:>9,} {hits[1]:>8,}"
        )

    def delta(field: str) -> int:
        return after.get(field, 0) - before.get(field, 0)

    db = after.get("db0", {})
    print("\n== Redis server ==")
    print(
        f"  redis {after['redis_version']}   maxmemory {after['maxmemory_human']}"
        f"   policy {after['maxmemory_policy']}   used now {after['used_memory_human']}"
        f" (peak {after['used_memory_peak_human']})"
    )
    print(
        f"  commands +{delta('total_commands_processed'):,}   keys expired +{delta('expired_keys'):,}"
        f"   keys evicted +{delta('evicted_keys'):,}   keys now {db.get('keys', 0):,}"
    )
    if after.get("aof_enabled"):
        print(
            f"  AOF on   size {fmt_bytes(before.get('aof_current_size', 0))} -> "
            f"{fmt_bytes(after['aof_current_size'])}   rewrites +{delta('aof_rewrites')}"
            f"   last write {after['aof_last_write_status']}"
        )
    else:
        print("  AOF off")


async def main() -> int:
    args = parse_args()
    r = aioredis.Redis(
        host=os.environ.get("REDIS_HOST", "localhost"),
        port=int(os.environ.get("REDIS_PORT", "6379")),
        password=os.environ.get("REDIS_PASSWORD"),
    )
    original_maxmemory = None
    try:
        if not await r.function_list(library="ratelimit"):
            print("Library 'ratelimit' is not loaded: did the redis-init service finish?")
            return 1
        if args.maxmemory:
            original_maxmemory = (await r.config_get("maxmemory"))["maxmemory"]
            await r.config_set("maxmemory", args.maxmemory)

        run_id = secrets.token_hex(3)
        before = await r.info()
        cap_note = " (this run only)" if args.maxmemory else ""
        print(
            f"Run {run_id}: {args.users:,} users (Zipf s={args.zipf}), limit {args.limit} per"
            f" {args.window_ms} ms, {args.concurrency} parallel clients, {args.duration:g} s\n"
            f"Redis maxmemory {before['maxmemory_human']}{cap_note}, policy {before['maxmemory_policy']},"
            # Counters left from an earlier run take memory and get evicted too:
            # wait one window between runs for a clean start.
            f" keys before the run {before.get('db0', {}).get('keys', 0):,}\n"
        )
        replies, elapsed = await run_load(r, args, run_id, before["evicted_keys"])
        after = await r.info()
    finally:
        if original_maxmemory is not None:
            await r.config_set("maxmemory", original_maxmemory)
        await r.aclose()

    if not replies:
        print("No requests completed.")
        return 1
    checks = check_counts(replies, args.limit, args.window_ms)
    report(args, replies, elapsed, checks, before, after)
    return 1 if checks.bad_users or checks.wrong_answers else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
