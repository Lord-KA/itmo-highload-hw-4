#!/usr/bin/env bash
# Compares how much data the same queries read under different PARTITION BY / ORDER BY.
#
# Copies analytics.events into a temporary `scratch` database under three layouts,
# merges each copy to one part per partition (OPTIMIZE FINAL), runs every query 3 times
# on the live table and on each copy, and prints the % of the 10M rows read plus the
# median duration. The query condition cache is disabled for the measured runs:
# otherwise repeated filters skip granules they already know do not match.
# The live table is only read; `scratch` is dropped at the end.
#
# Usage (with the compose stack running): bash scripts/compare_layouts.sh
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
ch() { docker compose exec -T clickhouse clickhouse-client --password "$CLICKHOUSE_PASSWORD" "$@"; }

cols="(event_time DateTime, event_type LowCardinality(String), user_id UInt64, country LowCardinality(String), amount Decimal(12, 2))"
tables=(L1_user10__country_type_time L2_month__country_type_time L3_month__type_time)
parts=("user_id % 10" "toYYYYMM(event_time)" "toYYYYMM(event_time)")
orders=("(country, event_type, event_time)" "(country, event_type, event_time)" "(event_type, event_time)")

ch -q "DROP DATABASE IF EXISTS scratch; CREATE DATABASE scratch" --multiquery
for i in "${!tables[@]}"; do
  ch --multiquery -q "
    CREATE TABLE scratch.${tables[$i]} $cols ENGINE = MergeTree
      PARTITION BY ${parts[$i]} ORDER BY ${orders[$i]};
    INSERT INTO scratch.${tables[$i]} SELECT * FROM analytics.events;
    OPTIMIZE TABLE scratch.${tables[$i]} FINAL;"
done

echo "=== layout: parts, granules, compressed size"
ch -q "SELECT table, count() parts, sum(marks) granules, formatReadableSize(sum(data_compressed_bytes)) compressed
       FROM system.parts WHERE active AND (database = 'scratch' OR (database = 'analytics' AND table = 'events'))
       GROUP BY table ORDER BY table FORMAT PrettyCompactMonoBlock"

names=(b_purchase country_NL one_day one_user a_full c_full)
queries=(
 "SELECT user_id, sum(amount) t FROM {T} WHERE event_type = 'purchase' GROUP BY user_id ORDER BY t DESC LIMIT 10"
 "SELECT sum(amount) FROM {T} WHERE country = 'NL'"
 "SELECT sum(amount) FROM {T} WHERE event_time >= '2026-10-15 00:00:00' AND event_time < '2026-10-16 00:00:00'"
 "SELECT sum(amount) FROM {T} WHERE user_id = 87718"
 "SELECT event_type, toStartOfHour(event_time) h, count() FROM {T} GROUP BY event_type, h"
 "SELECT country, quantiles(0.5,0.9,0.99)(amount) FROM {T} GROUP BY country"
)
run=$RANDOM
all=(analytics.events "${tables[@]/#/scratch.}")
for t in "${all[@]}"; do
  for i in "${!names[@]}"; do
    q="${queries[$i]//\{T\}/$t}"
    for rep in 1 2 3; do
      ch --use_query_condition_cache 0 --query_id "cmp-$run-${t#*.}-${names[$i]}-$rep" -q "$q FORMAT Null"
    done
  done
done
ch -q "SYSTEM FLUSH LOGS"

echo "=== % of rows read (condition cache off); median ms of 3 runs in brackets"
cell() { echo "concat(toString(maxIf(pct, layout = '$1')), '% (', toString(maxIf(ms, layout = '$1')), ')') AS $2"; }
ch -q "
  SELECT query,
    $(cell events live_table),
    $(cell L1_user10__country_type_time L1_user10_merged),
    $(cell L2_month__country_type_time L2_month_same_order),
    $(cell L3_month__type_time L3_month_type_time)
  FROM (
    SELECT extract(query_id, '^cmp-[0-9]+-([^-]+)-') AS layout,
           extract(query_id, '-([a-zA-Z]+_[a-zA-Z]+)-[0-9]\$') AS query,
           round(100 * max(read_rows) / 10000000, 1) AS pct,
           round(median(query_duration_ms)) AS ms
    FROM system.query_log
    WHERE query_id LIKE 'cmp-$run-%' AND type = 'QueryFinish'
    GROUP BY layout, query)
  GROUP BY query ORDER BY query
  FORMAT PrettyCompactMonoBlock"

ch -q "DROP DATABASE scratch"
