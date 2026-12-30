//! Measures the store without the network: one lock against sixteen, with and without the log.
//!
//! Run with `cargo run --release --example store_bench`.

use std::{
    error::Error,
    hint::black_box,
    sync::{
        Barrier,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use mini_redis::store::Store;

const KEYS: u64 = 100_000;
const RUN_FOR: Duration = Duration::from_millis(700);
const ROUNDS: usize = 5;

/// Returns operations per second. One in ten is a write.
fn measure(store: &Store, keys: &[Bytes], threads: u64) -> f64 {
    let value = Bytes::from_static(&[b'x'; 64]);
    let stop = AtomicBool::new(false);
    let ready = Barrier::new(usize::try_from(threads).unwrap_or(1) + 1);
    thread::scope(|scope| {
        let workers: Vec<_> = (1..=threads)
            .map(|seed| {
                let (value, stop, ready) = (&value, &stop, &ready);
                scope.spawn(move || {
                    // Xorshift: a fast random number generator, so that it costs little here.
                    let mut random = seed * 0x9E37_79B9_7F4A_7C15;
                    let mut done = 0_u32;
                    ready.wait();
                    while !stop.load(Ordering::Relaxed) {
                        random ^= random << 13;
                        random ^= random >> 7;
                        random ^= random << 17;
                        let key = &keys[usize::try_from(random % KEYS).unwrap_or(0)];
                        if (random >> 32) % 10 == 0 {
                            store.set(key, value, None, None);
                        } else {
                            let _ = black_box(store.get(key));
                        }
                        done += 1;
                    }
                    done
                })
            })
            .collect();
        ready.wait();
        let start = Instant::now();
        thread::sleep(RUN_FOR);
        stop.store(true, Ordering::Relaxed);
        let done: f64 = workers
            .into_iter()
            .map(|worker| f64::from(worker.join().unwrap_or(0)))
            .sum();
        done / start.elapsed().as_secs_f64()
    })
}

fn main() -> Result<(), Box<dyn Error>> {
    let keys: Vec<_> = (0..KEYS).map(|i| Bytes::from(format!("key:{i}"))).collect();
    let folder = std::env::temp_dir().join(format!("mini-redis-bench-{}", std::process::id()));
    std::fs::create_dir_all(&folder)?;

    println!("90% GET, 10% SET, 64-byte values, median (lowest to highest) of {ROUNDS} rounds");
    println!(
        "{:>7} {:>6} {:>4}  million operations per second",
        "threads", "shards", "log"
    );
    let mut stores = Vec::new();
    for log in [false, true] {
        for shards in [1, 16] {
            let store = if log {
                Store::open(&folder.join(format!("{shards}.aof")), shards)?
            } else {
                Store::in_memory(shards)
            };
            for key in &keys {
                store.set(key, &Bytes::from_static(&[b'x'; 64]), None, None);
            }
            stores.push((log, shards, store));
        }
    }

    // Take turns, so that anything else the computer does affects every case alike.
    let mut results = vec![Vec::new(); stores.len() * 2];
    for _ in 0..ROUNDS {
        for (i, (_, _, store)) in stores.iter().enumerate() {
            for (j, threads) in [1, 8].into_iter().enumerate() {
                store.flush_log();
                results[i * 2 + j].push(measure(store, &keys, threads) / 1e6);
            }
        }
    }
    for (i, rates) in results.iter_mut().enumerate() {
        rates.sort_by(f64::total_cmp);
        let (log, shards, _) = &stores[i / 2];
        println!(
            "{:>7} {shards:>6} {:>4}  {:.2} ({:.2} to {:.2})",
            [1, 8][i % 2],
            if *log { "yes" } else { "no" },
            rates[ROUNDS / 2],
            rates[0],
            rates[ROUNDS - 1],
        );
    }
    drop(stores);
    // The log writers may still hold their files for a moment.
    thread::sleep(Duration::from_secs(1));
    std::fs::remove_dir_all(&folder)?;
    Ok(())
}
