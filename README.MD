# HW4 part 1: Hadoop and MapReduce

## Start and inspect

```sh
cd part-1-hadoop
docker compose up --build -d
docker compose wait part1-run
docker compose logs hdfs-init part1-run
docker compose ps -a
```

The cluster contains of 3 DataNodes, 1 NameNode, 1 ResourceManager and 1 NodeManager (worker):

*pic-1*


## Generated events

Cluster is loaded with 5,808,601 rows, 5,808 (0.01%) of them are malformed:

- CSV with `event_id,user_id,type,produced_at,amount`, one line per event
- Sequential event IDs, user IDs in `1..100000`, UTC timestamps
- Event types `view`, `click`, `add_to_cart`, `purchase`, and `refund` with weights 55/25/10/8/2

## Map & reduce records count

Both runs use identical input, split settings, one reducer, and memory settings; only combiner enablement changes. `Map output records` counts mapper emissions before combining, so it remains the valid-row count in both runs. Map output records are all records minus malformed. After the combiner finishes, only 40 rows remain, because we have 8 jobs and 5 event types total.

Measured on the full 256 MiB input:

*pic-2*

Results counts:

| Counter | Without combiner | With combiner |
| --- | ---: | ---: |
| Map input records | 5,808,601 | 5,808,601 |
| Map output records | 5,802,793 | 5,802,793 |
| Reduce input records | 5,802,793 | 40 |
| Reduce shuffle bytes | 73,811,524 | 920 |
| Events.BadRows | 5,808 | 5,808 |

Actual results:

| Event type | Count | Sum amount |
| --- | ---: | ---: |
| add_to_cart | 581,033 | 0.00 |
| click | 1,452,897 | 0.00 |
| purchase | 464,525 | 232213963.03 |
| refund | 115,546 | -57739968.62 |
| view | 3,188,792 | 0.00 |

The performance is near-identical in time, but I saw slightly lower top mem usage (-12%) in combiner run.

## Killing one DataNode

I have stopped a DataNode:
```
docker compose stop datanode3
```
After a minute, cluster managed to find the missing node and showed 9 missing replicas (33%).
*pic-4*

I ran both jobs (with and without combiner) and got the same results. The time measurements are within error margin (that is quite big, 56-78s between identical combiner runs). RAM usage increase is very small too. So cluster can work (on same virtually allocated) as fast with 2 DataNodes as with 3. The only possible problem could be data loss.

# part 2: Clickhouse

## Partitioning & ordering

As I am used to working with sharded DBs, I tried to use a hash of user_id as a partitioning scheme, but on one node it showed a pretty poor performance, because on analytical queries, prunning was nonexistent.

After this, I decided to partition by month, I got (a) to work 25% faster. Its hard to be sure, but I think, this is due to easier workload paralleling between partitions, not prunning, it reads the whole table anyway. Queries (b) and (c) performance is not really affected by partitioning scheme.

As we don't time the inserts in this task, I chose the most complete ordering scheme: `ORDER BY (country, event_type, event_time)`.

## Q1
*pic-1*

## Q2
*pic-2*

## Q3
*pic-3*

# part 3:
