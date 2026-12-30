# Benchmarks

Measured on 30 December 2026 on a laptop: AMD Ryzen 5 5500U (6 cores, 12 threads), Windows 11.
The load generator ran on the same machine, and speeds varied noticeably between runs.

## One lock against sixteen

`cargo run --release --example store_bench` calls the store directly, without the network.
100,000 keys, 64-byte values, 90% `GET` and 10% `SET`. Median of 5 rounds, with the range.

| Threads | Shards | Log | Million operations per second |
|---|---|---|---|
| 1 | 1 | no | 1.13 (1.08 to 1.23) |
| 8 | 1 | no | 0.51 (0.46 to 0.52) |
| 1 | 16 | no | 1.15 (1.10 to 1.23) |
| 8 | 16 | no | **4.14** (3.95 to 4.65) |
| 1 | 1 | yes | 0.93 (0.91 to 0.95) |
| 8 | 1 | yes | 0.40 (0.37 to 0.40) |
| 1 | 16 | yes | 0.90 (0.79 to 0.96) |
| 8 | 16 | yes | **2.59** (2.36 to 2.84) |

With one lock, 8 threads are slower than 1, because they spend their time waiting for each other.

These are for the version with the memory limit. Before it, the 8-thread, 16-shard medians were
4.45 to 5.15 without the log and 3.15 to 3.85 with it, so tracking memory and key use may cost some
speed. Runs vary too much to give an exact figure.

## Over the network, next to Redis

`redis-benchmark -t set,get,incr -r 100000 -d 64 -c 50`, both logging with a disk sync every
second. Median requests per second of 3 runs, measured before the memory limit was added.

| Command | Pipeline | mini-redis | Redis 5.0.14 |
|---|---|---|---|
| `GET` | 1 | 47,319 | 47,847 |
| `SET` | 1 | 41,209 | 26,786 |
| `INCR` | 1 | 41,638 | 46,296 |
| `GET` | 16 | 371,058 | 352,113 |
| `SET` | 16 | 335,289 | 191,755 |
| `INCR` | 16 | 291,971 | 232,558 |

**This does not show that mini-redis is faster than Redis.** The Redis here is an old, unofficial
Windows build. It also does far more, and writes its log before replying, which mini-redis does not.
Without pipelining, both are probably limited by the network and the load generator.

## Memory limit

Growth in the process's memory, against the server's own estimate, with `--no-log`.

| Data | Real | Estimate |
|---|---|---|
| 300,000 keys, 10-byte values | 102.6 MB | 92.1 MB |
| The same, with an expiry | 126.2 MB | 115.0 MB |
| 2,000,000 keys of 100 bytes written, limit 100 MB | 114.4 MB | 100 MB |
| 1,000,000 keys of 100 bytes with an expiry written, limit 100 MB | 120.1 MB | 100 MB |
