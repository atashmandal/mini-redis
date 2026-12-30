//! Data commands, checked against the replies real Redis gives.

mod common;

use std::{sync::Arc, time::Duration};

use common::{Client, serve, start};
use mini_redis::store::{Eviction, MemoryLimit, Store};

const NIL: &str = "$-1\r\n";
const OK: &str = "+OK\r\n";
const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const NOT_INTEGER: &str = "-ERR value is not an integer or out of range\r\n";

async fn client() -> Client {
    Client::connect(start().await).await
}

#[tokio::test]
async fn set_then_get_and_overwrite() {
    let mut c = client().await;
    c.check("GET k", NIL).await;
    c.check("SET k one", OK).await;
    c.check("GET k", "$3\r\none\r\n").await;
    c.check("SET k two", OK).await;
    c.check("GET k", "$3\r\ntwo\r\n").await;
}

#[tokio::test]
async fn clients_share_data() {
    let address = start().await;
    Client::connect(address).await.check("SET k v", OK).await;
    Client::connect(address)
        .await
        .check("GET k", "$1\r\nv\r\n")
        .await;
}

#[tokio::test]
async fn set_nx_and_xx_are_conditional() {
    let mut c = client().await;
    c.check("SET k a XX", NIL).await;
    c.check("SET k a NX", OK).await;
    c.check("SET k b NX", NIL).await;
    c.check("GET k", "$1\r\na\r\n").await;
    c.check("SET k c XX", OK).await;
    c.check("GET k", "$1\r\nc\r\n").await;
    c.check("SET k d NX XX", "-ERR syntax error\r\n").await;
}

#[tokio::test]
async fn del_and_exists_count_keys() {
    let mut c = client().await;
    c.check("SET a 1", OK).await;
    c.check("SET b 1", OK).await;
    c.check("DBSIZE", ":2\r\n").await;
    c.check("EXISTS a b a missing", ":3\r\n").await;
    c.check("DEL a b missing", ":2\r\n").await;
    c.check("EXISTS a", ":0\r\n").await;
    c.check("DBSIZE", ":0\r\n").await;
}

#[tokio::test]
async fn counters() {
    let mut c = client().await;
    c.check("INCR n", ":1\r\n").await;
    c.check("INCRBY n 10", ":11\r\n").await;
    c.check("DECR n", ":10\r\n").await;
    c.check("GET n", "$2\r\n10\r\n").await;
    c.check("INCRBY n x", NOT_INTEGER).await;
    c.check("SET s abc", OK).await;
    c.check("INCR s", NOT_INTEGER).await;
    c.check("SET s 010", OK).await;
    c.check("INCR s", NOT_INTEGER).await;
    c.check("SET n 9223372036854775807", OK).await;
    c.check("INCR n", "-ERR increment or decrement would overflow\r\n")
        .await;
    c.check("GET n", "$19\r\n9223372036854775807\r\n").await;
}

#[tokio::test]
async fn concurrent_increments_are_not_lost() {
    let address = start().await;
    let mut tasks = Vec::new();
    for _ in 0..8 {
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(address).await;
            for _ in 0..200 {
                c.send(b"INCR n\r\n").await;
                c.expect(":").await;
                c.read_line().await;
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    Client::connect(address)
        .await
        .check("GET n", "$4\r\n1600\r\n")
        .await;
}

#[tokio::test]
async fn ttl_reports_missing_persistent_and_remaining() {
    let mut c = client().await;
    c.check("TTL k", ":-2\r\n").await;
    c.check("SET k v", OK).await;
    c.check("TTL k", ":-1\r\n").await;
    c.check("EXPIRE k 100", ":1\r\n").await;
    c.check("TTL k", ":100\r\n").await;
    c.check("PERSIST k", ":1\r\n").await;
    c.check("PERSIST k", ":0\r\n").await;
    c.check("TTL k", ":-1\r\n").await;
    c.check("EXPIRE missing 5", ":0\r\n").await;
}

#[tokio::test]
async fn expired_key_disappears() {
    let mut c = client().await;
    c.check("SET k v PX 50", OK).await;
    c.check("SET stays v", OK).await;
    // This tests timing itself, so a real wait is needed.
    tokio::time::sleep(Duration::from_millis(80)).await;
    c.check("GET k", NIL).await;
    c.check("EXISTS k stays", ":1\r\n").await;
}

#[tokio::test]
async fn overwriting_clears_expiry_but_incr_keeps_it() {
    let mut c = client().await;
    c.check("SET k 1 EX 100", OK).await;
    c.check("INCR k", ":2\r\n").await;
    c.check("TTL k", ":100\r\n").await;
    c.check("SET k v", OK).await;
    c.check("TTL k", ":-1\r\n").await;
}

#[tokio::test]
async fn expiry_edge_values() {
    let mut c = client().await;
    c.check(
        "SET k v EX 0",
        "-ERR invalid expire time in 'set' command\r\n",
    )
    .await;
    c.check(
        "SET k v EX 9223372036854775807",
        "-ERR invalid expire time in 'set' command\r\n",
    )
    .await;
    c.check("SET k v EX", "-ERR syntax error\r\n").await;
    c.check("SET k v", OK).await;
    c.check(
        "EXPIRE k 9223372036854775807",
        "-ERR invalid expire time in 'expire' command\r\n",
    )
    .await;
    c.check("EXPIRE k x", NOT_INTEGER).await;
    c.check("EXPIRE k -1", ":1\r\n").await;
    c.check("GET k", NIL).await;
}

#[tokio::test]
async fn lists_push_pop_and_range() {
    let mut c = client().await;
    c.check("RPUSH l b c", ":2\r\n").await;
    c.check("LPUSH l a z", ":4\r\n").await;
    c.check(
        "LRANGE l 0 -1",
        "*4\r\n$1\r\nz\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n",
    )
    .await;
    c.check("LRANGE l -2 100", "*2\r\n$1\r\nb\r\n$1\r\nc\r\n")
        .await;
    c.check("LRANGE l 3 1", "*0\r\n").await;
    c.check("LRANGE missing 0 -1", "*0\r\n").await;
    c.check("LPOP l", "$1\r\nz\r\n").await;
    c.check("RPOP l", "$1\r\nc\r\n").await;
    c.check("LLEN l", ":2\r\n").await;
    c.check("TYPE l", "+list\r\n").await;
    c.check("LPOP l", "$1\r\na\r\n").await;
    c.check("LPOP l", "$1\r\nb\r\n").await;
    c.check("LPOP l", NIL).await;
    c.check("EXISTS l", ":0\r\n").await;
    c.check("TYPE l", "+none\r\n").await;
}

#[tokio::test]
async fn wrong_type_is_an_error_and_changes_nothing() {
    let mut c = client().await;
    c.check("SET s v", OK).await;
    c.check("RPUSH l v", ":1\r\n").await;
    for command in [
        "LPUSH s x",
        "LPOP s",
        "LLEN s",
        "LRANGE s 0 -1",
        "GET l",
        "INCR l",
    ] {
        c.check(command, WRONG_TYPE).await;
    }
    c.check("GET s", "$1\r\nv\r\n").await;
    c.check("LLEN l", ":1\r\n").await;
    c.check("SET l now-a-string", OK).await;
    c.check("TYPE l", "+string\r\n").await;
}

#[tokio::test]
async fn full_memory_refuses_only_commands_that_store_more() {
    const FULL: &str = "-OOM command not allowed when used memory > 'maxmemory'.\r\n";
    let mut store = Store::in_memory(4);
    store.limit_memory(MemoryLimit {
        bytes: 1,
        eviction: Eviction::Never,
    });
    let mut c = Client::connect(serve(Arc::new(store)).await).await;
    // The first one fits, because the store is empty when it arrives.
    c.check("RPUSH l a b", ":2\r\n").await;
    for command in ["SET k v", "INCR n", "RPUSH l c", "LPUSH l c"] {
        c.check(command, FULL).await;
    }
    c.check("LLEN l", ":2\r\n").await;
    c.check("EXPIRE l 100", ":1\r\n").await;
    c.check("PERSIST l", ":1\r\n").await;
    c.check("LPOP l", "$1\r\na\r\n").await;
    c.check("DEL l", ":1\r\n").await;
    c.check("SET k v", OK).await;
}
