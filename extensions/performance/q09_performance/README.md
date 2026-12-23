# Extension: Spark performance on the Q9 aggregation

**Query:** load of each machine per 5 minutes (22 million task_usage rows,
10 gzip files).

**Setup:** one machine with 12 logical cores and 14 GiB of RAM, Spark 4.3.0
in local mode, Java 17, 6 GB driver memory. One warm-up run, then 5 timed
runs per value. Times below are medians; graphs show means with 95% CI.

## Number of cores

| Cores    | 1    | 2    | 4    | 8    | 12   |
|----------|------|------|------|------|------|
| Time (s) | 70.8 | 43.4 | 35.2 | 28.6 | 23.1 |

12 cores are 3.1 times faster than 1: far from linear. A likely reason is
that gzip files cannot be split, so reading uses at most 10 tasks.

![Cores](results/q09_cores.png)

## Shuffle partitions (adaptive execution disabled)

| Partitions | 10   | 50   | 200  | 1000 |
|------------|------|------|------|------|
| Time (s)   | 21.4 | 21.4 | 22.6 | 24.0 |

Small effect. 1000 partitions are about 12% slower than 10, probably because
of scheduling overhead for a small result.

![Partitions](results/q09_partitions.png)

## Caching (the result is computed 3 times)

| Cache    | without | with |
|----------|---------|------|
| Time (s) | 58.1    | 22.0 |

Caching makes the 3 actions 2.6 times faster, since the files are read and
aggregated only once.

![Cache](results/q09_cache.png)

**Limits:** one machine in local mode, one query; other programs may have
affected the timings.
