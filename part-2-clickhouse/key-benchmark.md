# Partition / sort key benchmark

Setup: ClickHouse 26.8.63.7, 10M rows from `initdb/03_seed.sql`, VM with 4 vCPU / 2.4 GiB RAM.
Method: `scripts/compare_layouts.sh` copies `analytics.events` into three layouts, merges each
copy to one part per partition, and runs every query 3 times with the query condition cache
off. Cells: % of the 10M rows read (median duration of 3 runs, ms). Rows read is the reliable
metric; durations on this VM are noisy.

| Layout | PARTITION BY | ORDER BY |
|---|---|---|
| live table | as in `01_schema.sql` at the time | as in `01_schema.sql` at the time |
| L1 | `user_id % 10` | `(country, event_type, event_time)` |
| L2 | `toYYYYMM(event_time)` | `(country, event_type, event_time)` |
| L3 | `toYYYYMM(event_time)` | `(event_type, event_time)` |

| Query | SQL |
|---|---|
| b_purchase | `SELECT user_id, sum(amount) t FROM events WHERE event_type = 'purchase' GROUP BY user_id ORDER BY t DESC LIMIT 10` |
| country_NL | `SELECT sum(amount) FROM events WHERE country = 'NL'` |
| one_day | `SELECT sum(amount) FROM events WHERE event_time >= '2026-10-15 00:00:00' AND event_time < '2026-10-16 00:00:00'` |
| one_user | `SELECT sum(amount) FROM events WHERE user_id = 87718` |
| a_full | `SELECT event_type, toStartOfHour(event_time) h, count() FROM events GROUP BY event_type, h` |
| c_full | `SELECT country, quantiles(0.5,0.9,0.99)(amount) FROM events GROUP BY country` |

## Run 1: live table `PARTITION BY user_id % 10`, `ORDER BY (country, event_type, event_time)`

2026-12-13. The live table was in its post-seed state: 28 active parts.

| Query | live table (28 parts) | L1 user10, merged (10 parts) | L2 month, same order (3 parts) | L3 month, type+time (3 parts) |
|---|---|---|---|---|
| a_full | 100% (562) | 100% (495) | 100% (491) | 100% (461) |
| b_purchase | 39.8% (285) | 24.2% (276) | 12.8% (139) | 8.2% (139) |
| c_full | 100% (196) | 100% (160) | 100% (136) | 100% (138) |
| country_NL | 5.7% (23) | 4.8% (14) | 4.2% (14) | 100% (105) |
| one_day | 65.6% (130) | 50.9% (80) | 8.4% (20) | 1.8% (15) |
| one_user | 10% (38) | 10% (12) | 100% (100) | 100% (94) |

| Table | Parts | Granules | Compressed |
|---|---|---|---|
| live table | 28 | 1258 | 77.21 MiB |
| L1 | 10 | 1238 | 76.98 MiB |
| L2 | 3 | 1225 | 82.32 MiB |
| L3 | 3 | 1225 | 85.15 MiB |

Why the live table had 28 parts (`system.part_log`): the 10M-row `INSERT ... SELECT` was cut
into 9 blocks of ~1.1M rows (`min_insert_block_size_rows` = 1,048,449). Every block contained
all 10 user buckets, so each block became 10 parts: 90 new parts of ~111k rows. 10 background
merges then left 1-4 parts per partition:

| Partition | Parts | Rows per part |
|---|---|---|
| 0 | 2 | 889453, 110176 |
| 1 | 1 | 1000505 |
| 2 | 4 | 666372, 110988, 110756, 110425 |
| 3 | 3 | 778252, 111324, 110779 |
| 4 | 4 | 664997, 111755, 111144, 110239 |
| 5 | 3 | 778452, 111321, 110297 |
| 6 | 2 | 890937, 110413 |
| 7 | 4 | 667196, 111274, 111248, 110211 |
| 8 | 4 | 667467, 111341, 111194, 110630 |
| 9 | 1 | 1000854 |

With the query condition cache on (the default), a repeated `user_id = 87718` read only 1.5%
of the rows instead of 10%: the cache remembered which granules had no match.

## Run 2: live table `PARTITION BY toYYYYMM(event_time)`, `ORDER BY (country, event_type, event_time)`

2026-12-13, after switching `01_schema.sql` to monthly partitions and reseeding (new random
data, same distributions). The live table was in its post-seed state: 12 active parts, 4 per
month (9 insert blocks x 3 months = 27 new parts, partly merged). Durations in this run were
much noisier than in run 1 (e.g. L1 a_full 1668 ms vs 495 ms), so compare rows read.

| Query | live table (12 parts) | L1 user10, merged (10 parts) | L2 month, same order (3 parts) | L3 month, type+time (3 parts) |
|---|---|---|---|---|
| a_full | 100% (807) | 100% (1668) | 100% (654) | 100% (1057) |
| b_purchase | 26.6% (409) | 23.8% (189) | 12.5% (104) | 8.3% (54) |
| c_full | 100% (256) | 100% (995) | 100% (325) | 100% (259) |
| country_NL | 4.7% (25) | 4.5% (21) | 4.2% (12) | 100% (195) |
| one_day | 16.3% (68) | 50.9% (175) | 8.6% (28) | 1.9% (15) |
| one_user | 100% (190) | 10% (29) | 100% (201) | 100% (156) |

| Table | Parts | Granules | Compressed |
|---|---|---|---|
| live table | 12 | 1235 | 82.89 MiB |
| L1 | 10 | 1238 | 76.97 MiB |
| L2 | 3 | 1225 | 82.31 MiB |
| L3 | 3 | 1225 | 85.14 MiB |

## Live table before and after (rows read)

| Query | `user_id % 10`, 28 parts | `toYYYYMM`, 12 parts |
|---|---|---|
| a_full | 100% | 100% |
| b_purchase | 39.8% | 26.6% |
| c_full | 100% | 100% |
| country_NL | 5.7% | 4.7% |
| one_day | 65.6% | 16.3% |
| one_user | 10% | 100% |
