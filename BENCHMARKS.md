# Benchmarks

Measured on 30 December 2026 on a laptop: AMD Ryzen 5 5500U (6 cores, 12 threads), Windows 11.
The load generator ran on the same machine, and speeds varied noticeably between runs.

## One lock against sixteen

`cargo run --release --example store_bench` calls the store directly, without the network.
100,000 keys, 64-byte values, 90% `GET` and 10% `SET`. Median of 5 rounds, with the range.

| Threads | Shards | Log | Million operations per second |
|---|---|---|---|
| 1 | 1 | no | 1.21 (0.85 to 1.30) |
| 8 | 1 | no | 0.54 (0.38 to 0.57) |
| 1 | 16 | no | 1.30 (0.72 to 1.34) |
| 8 | 16 | no | **5.15** (2.98 to 5.53) |
| 1 | 1 | yes | 0.72 (0.62 to 0.87) |
| 8 | 1 | yes | 0.35 (0.31 to 0.40) |
| 1 | 16 | yes | 0.71 (0.64 to 0.88) |
| 8 | 16 | yes | **3.15** (2.60 to 4.07) |

With one lock, 8 threads are slower than 1, because they spend their time waiting for each other.

## Over the network, next to Redis

`redis-benchmark -t set,get,incr -r 100000 -d 64 -c 50`, both logging with a disk sync every
second. Median requests per second of 3 runs.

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
