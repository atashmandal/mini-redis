# shardis

[![tests](https://github.com/atashmandal/shardis/actions/workflows/tests.yml/badge.svg)](https://github.com/atashmandal/shardis/actions/workflows/tests.yml)
[![crates.io](https://img.shields.io/crates/v/shardis)](https://crates.io/crates/shardis)

An in-memory key-value server in Rust that speaks the Redis protocol, so `redis-cli`
and `redis-benchmark` work with it. Data survives a crash through an append-only log.

```bash
cargo install shardis
shardis                          # listens on 127.0.0.1:6380
redis-cli -p 6380 SET greeting hello EX 60
redis-cli -p 6380 GET greeting
```

Options: `--port`, `--shards`, `--log <file>`, `--no-log`, `--max-memory`, `--eviction`. See `--help`.

To run it from the source code instead, use `cargo run --release --` in place of `shardis`.

To use it as a cache that never outgrows a set size:

```bash
shardis --max-memory 100mb --eviction allkeys-lru
```

## Commands

| Group | Commands |
|---|---|
| Strings | `GET`, `SET` (`EX`, `PX`, `PXAT`, `NX`, `XX`), `INCR`, `DECR`, `INCRBY`, `DECRBY` |
| Keys | `DEL`, `EXISTS`, `TYPE`, `EXPIRE`, `PEXPIRE`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LREM`, `LMOVE`, `BLMOVE` |
| Messages | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Server | `PING`, `ECHO`, `QUIT`, `DBSIZE`, `BGREWRITEAOF` |

## How it works

```mermaid
flowchart LR
    C[Clients] -->|TCP| S[server<br/>one task per client]
    S --> P[resp + command<br/>bytes to commands]
    P --> D[store<br/>16 locked shards]
    P --> H[pubsub]
    D -->|queue| W[log writer<br/>one thread]
    W --> F[(append-only log)]
    F -->|replayed at start| D
```

- **Sharded locks.** Keys are split across 16 maps, each with its own lock, so clients
  using different keys rarely wait for each other.
- **Log order.** A change joins the log queue while its shard is still locked, so the log
  has each key's changes in the order they happened.
- **Expiry.** An expired key is removed when it is next used, and by a sweep every 100 ms.
  Each shard keeps its deadlines sorted, so the sweep looks only at keys that are due.
- **Crash recovery.** An unfinished last entry is cut off. Damage anywhere else stops the
  server from starting, because skipping it would silently lose data.
- **Log rewriting.** Once the log passes 64 MiB and has doubled since the last rewrite,
  it is replaced by a shorter one. Clients pause only while the data is copied in memory.
- **Job queues.** `BLMOVE` waits for an item, then moves it to another list in one step. A worker
  can keep each job in an "in progress" list until it is done, so a crash does not lose it. The
  lists may be behind different locks, so locks are always taken in the same order to
  prevent a deadlock.
- **Memory limit.** All data is held in memory, with no limit unless `--max-memory` is set. When
  it is full, the server either refuses commands that store more (`noeviction`, the default)
  or removes keys (`allkeys-lru`). To pick one, it takes the
  fuller of two random shards, compares five random keys in it and removes the least recently
  used. So it does not have to keep every key in order of use.
- **Slow subscribers** are disconnected after 1,024 waiting messages, so they cannot use
  up the server's memory.

## Performance

See [BENCHMARKS.md](BENCHMARKS.md). With 8 threads, 16 locks handled about 8 times as many
operations as one lock (4.14M against 0.51M per second, measured without the network).

## Limits

- **Replies do not wait for the disk.** If the process is killed, changes still in the queue
  are lost, normally a few milliseconds' worth. A power cut can lose about a second. These are
  estimates from the design, not measurements.
- If a write to the log fails, the server refuses further changes until it is restarted.
- Memory use is an estimate, and one command can go over the limit. In tests with a 100 MB limit
  the process grew by 114 to 120 MB. Network buffers and the copy made during a log rewrite
  come on top.
- If the disk cannot keep up, the queue fills and clients wait.
- Commands on several keys, such as `DEL a b`, are not atomic. `LMOVE` and `BLMOVE` are.
- A client that has just arrived may take an item before one that has been waiting longer.
- Two servers must not share a log file. Nothing prevents this if their ports differ.
- There is no password, so it only accepts clients on the same machine.
- There is no replication, clustering, transactions or scripting.

## Tests

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```

The tests cut the log at every byte, kill the real server while it is writing, and rewrite the
log while four threads change data. One known gap: the rewrite test catches a change slipping
past the snapshot when that gap is widened to 1 ms, but not reliably at its natural length of
microseconds.

## License

[MIT](LICENSE). This is an independent project. It is not connected to Redis Ltd.
