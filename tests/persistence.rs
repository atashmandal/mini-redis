//! Data must survive restarts, crashes and log rewrites.
#![allow(clippy::unwrap_used, reason = "a failed helper should fail the test")]

mod common;

use std::{
    fs,
    io::{BufRead, BufReader},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    thread,
    time::Duration,
};

use bytes::Bytes;
use common::Client;
use mini_redis::store::{End, Eviction, Expiry, ListMove, MemoryLimit, Store, TimeToLive};

/// A log in its own folder, deleted when the test ends.
struct TempLog(PathBuf);

impl TempLog {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let folder = std::env::temp_dir().join(format!("mini-redis-{}-{id}", std::process::id()));
        fs::create_dir_all(&folder).unwrap();
        Self(folder.join("test.aof"))
    }

    fn open(&self) -> Store {
        Store::open(&self.0, 4).unwrap()
    }
}

impl Drop for TempLog {
    fn drop(&mut self) {
        // A log writer may still hold the file for a moment, so ignore a failure.
        let _ = fs::remove_dir_all(self.0.parent().unwrap());
    }
}

fn b(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

#[test]
fn every_kind_of_change_survives_a_restart_and_a_rewrite() {
    let log = TempLog::new();
    let check = |store: &Store| {
        assert_eq!(store.len(), 5);
        assert_eq!(store.get(&b("text")), Ok(Some(b("line\r\nbreak"))));
        assert_eq!(store.get(&b("n")), Ok(Some(b("5"))));
        assert_eq!(store.range(&b("list"), 0, -1), Ok(vec![b("b"), b("c")]));
        assert_eq!(store.time_to_live(&b("kept")), TimeToLive::Forever);
        let TimeToLive::Remaining(ms) = store.time_to_live(&b("timed")) else {
            panic!("the expiry was lost");
        };
        assert!((90_000..=100_000).contains(&ms), "{ms}");
    };

    let store = log.open();
    store.set(&b("text"), &b("line\r\nbreak"), None, None);
    store.increment(&b("n"), 5).unwrap();
    store
        .push(&b("list"), End::Right, &[b("b"), b("c"), b("d")])
        .unwrap();
    store.push(&b("list"), End::Left, &[b("a")]).unwrap();
    store.pop(&b("list"), End::Left).unwrap();
    store.pop(&b("list"), End::Right).unwrap();
    store.set(&b("kept"), &b("v"), Some(Expiry::In(100_000)), None);
    store.persist(&b("kept"));
    store.set(&b("timed"), &b("v"), None, None);
    store.expire(&b("timed"), Expiry::In(100_000));
    store.set(&b("gone"), &b("v"), None, None);
    store.delete(&b("gone"));
    check(&store);
    store.flush_log();

    let store = log.open();
    check(&store);
    let before = fs::metadata(&log.0).unwrap().len();
    store.rewrite_log().unwrap();
    assert!(fs::metadata(&log.0).unwrap().len() < before);
    check(&store);
    store.set(&b("text"), &b("after"), None, None);
    store.set(&b("text"), &b("line\r\nbreak"), None, None);
    store.flush_log();
    check(&log.open());
}

#[test]
fn deadlines_that_pass_while_stopped_are_honoured() {
    let log = TempLog::new();
    let store = log.open();
    store.set(&b("dies"), &b("v"), Some(Expiry::In(30)), None);
    store.set(&b("saved"), &b("v"), Some(Expiry::In(30)), None);
    store.persist(&b("saved"));
    store.flush_log();
    drop(store);
    thread::sleep(Duration::from_millis(60));

    let store = log.open();
    assert_eq!(store.get(&b("dies")), Ok(None));
    assert_eq!(store.get(&b("saved")), Ok(Some(b("v"))));
}

#[test]
fn log_cut_at_any_byte_keeps_every_complete_entry() {
    let full = TempLog::new();
    let store = full.open();
    let mut ends = vec![0];
    for i in 0..3 {
        store.set(&b(&format!("k{i}")), &b("value"), None, None);
        store.flush_log();
        ends.push(fs::read(&full.0).unwrap().len());
    }
    let bytes = fs::read(&full.0).unwrap();

    for cut in 0..=bytes.len() {
        let log = TempLog::new();
        fs::write(&log.0, &bytes[..cut]).unwrap();
        let complete = ends.iter().filter(|end| **end <= cut).count() - 1;
        let store = log.open();
        assert_eq!(store.len(), complete, "cut at {cut}");
        // The unfinished part must be gone, or this entry would be unreadable.
        store.set(&b("new"), &b("v"), None, None);
        store.flush_log();
        assert_eq!(log.open().len(), complete + 1, "cut at {cut}");
    }
}

#[test]
fn damage_in_the_middle_is_an_error_and_leaves_the_file_alone() {
    let log = TempLog::new();
    let store = log.open();
    store.set(&b("a"), &b("1"), None, None);
    store.set(&b("b"), &b("2"), None, None);
    store.flush_log();
    drop(store);
    let mut bytes = fs::read(&log.0).unwrap();
    bytes[4] = b'!';
    fs::write(&log.0, &bytes).unwrap();

    let error = Store::open(&log.0, 4).unwrap_err().to_string();
    assert!(error.contains("damaged at byte 0"), "{error}");
    assert_eq!(fs::read(&log.0).unwrap(), bytes);
}

#[test]
fn rewriting_under_load_loses_and_repeats_nothing() {
    const WORKERS: usize = 4;
    const LISTS: usize = 50;
    let log = TempLog::new();
    // Many shards take longer to unlock, which gives a change more chance to slip through.
    let store = Store::open(&log.0, 256).unwrap();
    let stop = AtomicBool::new(false);
    let key = |worker: usize, list: usize| b(&format!("{worker}:{list}"));
    thread::scope(|scope| {
        for worker in 0..WORKERS {
            let (store, stop) = (&store, &stop);
            scope.spawn(move || {
                // One lost or repeated push or pop leaves its list wrong for good.
                for i in 0.. {
                    let key = key(worker, i % LISTS);
                    let item = b(&i.to_string());
                    if store.push(&key, End::Right, &[item]).unwrap() > 5 {
                        store.pop(&key, End::Left).unwrap();
                    }
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                }
            });
        }
        for _ in 0..100 {
            store.rewrite_log().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
    });
    store.flush_log();

    let restored = log.open();
    for worker in 0..WORKERS {
        for list in 0..LISTS {
            let key = key(worker, list);
            let items = store.range(&key, 0, -1).unwrap();
            assert_eq!(restored.range(&key, 0, -1), Ok(items), "{key:?}");
        }
    }
}

#[test]
fn evicted_keys_stay_gone_after_a_restart() {
    let log = TempLog::new();
    let mut store = log.open();
    store.limit_memory(MemoryLimit {
        bytes: 20_000,
        eviction: Eviction::LeastRecentlyUsed,
    });
    thread::scope(|scope| {
        for worker in 0..4 {
            let store = &store;
            scope.spawn(move || {
                for i in 0..500 {
                    assert!(store.make_room());
                    store.set(&b(&format!("{worker}:{i}")), &b("v"), None, None);
                }
            });
        }
    });
    assert!(store.len() < 2_000);
    store.flush_log();

    let restored = log.open();
    assert_eq!(restored.len(), store.len());
    assert_eq!(restored.memory_used(), store.memory_used());
}

#[test]
fn moves_and_removals_survive_a_rewrite_under_load() {
    const JOBS: usize = 20;
    let log = TempLog::new();
    let store = Store::open(&log.0, 256).unwrap();
    let list = |i: usize| b(&format!("list{i}"));
    for i in 0..JOBS {
        store
            .push(&list(i), End::Right, &[b(&format!("job{i}")), b("extra")])
            .unwrap();
    }
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        for worker in 0..4 {
            let (store, stop) = (&store, &stop);
            scope.spawn(move || {
                let mut i = worker;
                while !stop.load(Ordering::Relaxed) {
                    i += 7;
                    let action = ListMove {
                        source: list(i % JOBS),
                        destination: list((i / JOBS) % JOBS),
                        from: End::Left,
                        to: End::Right,
                    };
                    store.list_move(&action).unwrap();
                    if store
                        .list_remove(&action.destination, -1, &b("extra"))
                        .unwrap()
                        > 0
                    {
                        store
                            .push(&action.source, End::Left, &[b("extra")])
                            .unwrap();
                    }
                }
            });
        }
        for _ in 0..40 {
            store.rewrite_log().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
    });
    store.flush_log();

    let restored = log.open();
    let mut items = 0;
    for i in 0..JOBS {
        let want = store.range(&list(i), 0, -1).unwrap();
        items += want.len();
        assert_eq!(restored.range(&list(i), 0, -1), Ok(want), "list{i}");
    }
    assert_eq!(items, JOBS * 2);
}

/// The real program, killed without warning when dropped.
struct Server {
    process: Child,
    address: SocketAddr,
}

impl Server {
    fn start(log: &Path) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_mini-redis"))
            .args(["--port", "0", "--log"])
            .arg(log)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(process.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let address = line.split(' ').nth(3).unwrap().parse().unwrap();
        Self { process, address }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.process.kill().unwrap();
        self.process.wait().unwrap();
    }
}

#[tokio::test]
async fn killed_server_recovers_without_gaps() {
    const SETTLED: usize = 500;
    let log = TempLog::new();
    let server = Server::start(&log.0);
    let mut client = Client::connect(server.address).await;
    for i in 0..SETTLED {
        client.check(&format!("SET k{i} v"), "+OK\r\n").await;
    }
    // Far less than the one-second disk sync: a killed process must not need it.
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Kill it while it is still working through these.
    let more: String = (SETTLED..50_000)
        .map(|i| format!("SET k{i} v\r\n"))
        .collect();
    client.send(more.as_bytes()).await;
    drop(server);

    let store = log.open();
    let recovered = store.len();
    assert!(recovered >= SETTLED, "only {recovered} keys");
    for i in 0..recovered {
        assert!(
            store.exists(&b(&format!("k{i}"))),
            "k{i} of {recovered} is missing"
        );
    }

    let server = Server::start(&log.0);
    let mut client = Client::connect(server.address).await;
    client.check("DBSIZE", &format!(":{recovered}\r\n")).await;
}

#[tokio::test]
async fn log_can_be_rewritten_on_request() {
    let log = TempLog::new();
    let store = Arc::new(log.open());
    let mut client = Client::connect(common::serve(Arc::clone(&store)).await).await;
    for _ in 0..100 {
        client.send(b"INCR n\r\n").await;
        client.read_line().await;
    }
    client
        .check(
            "BGREWRITEAOF",
            "+Background append only file rewriting started\r\n",
        )
        .await;
    let short = b"*3\r\n$3\r\nSET\r\n$1\r\nn\r\n$3\r\n100\r\n";
    for _ in 0..500 {
        if fs::read(&log.0).is_ok_and(|bytes| bytes == short) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the log was not rewritten");
}
