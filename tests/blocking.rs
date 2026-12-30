//! Moving list items, with and without waiting for them.

mod common;

use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, Instant},
};

use common::{Client, serve, start};
use mini_redis::store::Store;

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

/// Gives a request time to reach the server and start waiting.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn move_and_remove() {
    let mut c = Client::connect(start().await).await;
    c.check("LMOVE a b LEFT RIGHT", "$-1\r\n").await;
    c.check("RPUSH a 1 2 3", ":3\r\n").await;
    c.check("LMOVE a b LEFT RIGHT", "$1\r\n1\r\n").await;
    c.check("lmove a b right left", "$1\r\n3\r\n").await;
    c.check("LRANGE b 0 -1", "*2\r\n$1\r\n3\r\n$1\r\n1\r\n")
        .await;
    c.check("LMOVE a b LEFT LEFT", "$1\r\n2\r\n").await;
    c.check("EXISTS a", ":0\r\n").await;
    c.check("LMOVE a b LEFT UP", "-ERR syntax error\r\n").await;

    c.check("RPUSH r x y x y x", ":5\r\n").await;
    c.check("LREM r -1 x", ":1\r\n").await;
    c.check("LREM r 1 y", ":1\r\n").await;
    c.check("LRANGE r 0 -1", "*3\r\n$1\r\nx\r\n$1\r\nx\r\n$1\r\ny\r\n")
        .await;
    c.check("LREM r 0 x", ":2\r\n").await;
    c.check("LREM r 0 nope", ":0\r\n").await;
    c.check("LREM r 0 y", ":1\r\n").await;
    c.check("EXISTS r", ":0\r\n").await;
}

#[tokio::test]
async fn wrong_type_changes_nothing() {
    let mut c = Client::connect(start().await).await;
    c.check("SET text v", "+OK\r\n").await;
    c.check("RPUSH l 1", ":1\r\n").await;
    c.check("LMOVE text l LEFT LEFT", WRONG_TYPE).await;
    c.check("LMOVE l text LEFT LEFT", WRONG_TYPE).await;
    c.check("BLMOVE l text LEFT LEFT 0", WRONG_TYPE).await;
    c.check("LREM text 0 v", WRONG_TYPE).await;
    c.check("LRANGE l 0 -1", "*1\r\n$1\r\n1\r\n").await;
}

#[tokio::test]
async fn waits_for_an_item_then_answers_later_requests() {
    let address = start().await;
    let mut worker = Client::connect(address).await;
    worker
        .send(b"PING\r\nBLMOVE jobs doing RIGHT LEFT 0\r\nLLEN doing\r\n")
        .await;
    worker.expect("+PONG\r\n").await;
    settle().await;
    Client::connect(address)
        .await
        .check("LPUSH jobs 7", ":1\r\n")
        .await;
    worker.expect("$1\r\n7\r\n:1\r\n").await;
}

#[tokio::test]
async fn an_item_that_is_already_there_is_taken_at_once() {
    let mut c = Client::connect(start().await).await;
    c.check("LPUSH jobs 7", ":1\r\n").await;
    c.check("BLMOVE jobs doing RIGHT LEFT 0", "$1\r\n7\r\n")
        .await;
}

#[tokio::test]
async fn gives_up_after_the_timeout() {
    let mut c = Client::connect(start().await).await;
    let start = Instant::now();
    c.check("BLMOVE jobs doing RIGHT LEFT 0.1", "*-1\r\n").await;
    assert!(start.elapsed() >= Duration::from_millis(100));
    c.check("LPUSH jobs 7", ":1\r\n").await;
    c.check("LLEN jobs", ":1\r\n").await;
}

#[tokio::test]
async fn a_client_that_left_does_not_take_an_item() {
    let address = start().await;
    let mut gone = Client::connect(address).await;
    gone.send(b"BLMOVE jobs doing RIGHT LEFT 0\r\n").await;
    settle().await;
    drop(gone);
    settle().await;
    let mut c = Client::connect(address).await;
    c.check("LPUSH jobs 7", ":1\r\n").await;
    settle().await;
    c.check("LLEN jobs", ":1\r\n").await;
}

#[tokio::test]
async fn a_failed_move_passes_the_item_on_to_the_next_client() {
    let address = start().await;
    let mut c = Client::connect(address).await;
    let mut bad = Client::connect(address).await;
    let mut good = Client::connect(address).await;
    bad.send(b"BLMOVE jobs text RIGHT LEFT 0\r\n").await;
    settle().await;
    good.send(b"BLMOVE jobs doing RIGHT LEFT 0\r\n").await;
    settle().await;
    c.check("SET text v", "+OK\r\n").await;
    c.check("LPUSH jobs 7", ":1\r\n").await;
    bad.expect(WRONG_TYPE).await;
    good.expect("$1\r\n7\r\n").await;
}

#[tokio::test]
async fn a_move_wakes_clients_waiting_for_its_destination() {
    let address = start().await;
    let mut last = Client::connect(address).await;
    let mut middle = Client::connect(address).await;
    last.send(b"BLMOVE b c LEFT LEFT 0\r\n").await;
    middle.send(b"BLMOVE a b LEFT LEFT 0\r\n").await;
    settle().await;
    Client::connect(address)
        .await
        .check("LPUSH a 7", ":1\r\n")
        .await;
    middle.expect("$1\r\n7\r\n").await;
    last.expect("$1\r\n7\r\n").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_job_reaches_exactly_one_worker() {
    const WORKERS: usize = 8;
    const JOBS: usize = 2_000;
    let store = Arc::new(Store::in_memory(16));
    let address = serve(Arc::clone(&store)).await;
    let mut workers = Vec::new();
    for _ in 0..WORKERS {
        workers.push(tokio::spawn(async move {
            let mut client = Client::connect(address).await;
            let mut done = Vec::new();
            loop {
                client.send(b"BLMOVE jobs doing RIGHT LEFT 0\r\n").await;
                client.read_line().await;
                let job = client.read_text_line().await;
                if job == "stop" {
                    return done;
                }
                done.push(job);
            }
        }));
    }
    let mut producer = Client::connect(address).await;
    for job in 0..JOBS / 4 {
        // Several at a time, so that one wake-up has to serve several workers.
        let jobs: Vec<_> = (0..4).map(|i| (job * 4 + i).to_string()).collect();
        producer
            .send(format!("LPUSH jobs {}\r\n", jobs.join(" ")).as_bytes())
            .await;
        producer.read_line().await;
    }
    producer
        .send(format!("LPUSH jobs{}\r\n", " stop".repeat(WORKERS)).as_bytes())
        .await;

    let mut done = Vec::new();
    for worker in workers {
        let jobs = tokio::time::timeout(Duration::from_secs(20), worker).await;
        done.extend(jobs.expect("no worker is stuck").unwrap());
    }
    assert_eq!(done.len(), JOBS);
    assert_eq!(done.iter().collect::<BTreeSet<_>>().len(), JOBS);
}
