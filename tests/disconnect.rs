//! What the real program prints when clients leave without saying goodbye.

mod common;

use std::{
    io::{BufRead, BufReader, Read},
    process::{Command, Stdio},
    time::Duration,
};

use common::Client;

#[tokio::test]
async fn clients_that_vanish_are_not_reported_as_errors() {
    let mut process = Command::new(env!("CARGO_BIN_EXE_shardis"))
        .args(["--port", "0", "--no-log"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(process.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let address = line.split(' ').nth(3).unwrap().parse().unwrap();

    let mut idle = Client::connect(address).await;
    idle.check("PING", "+PONG\r\n").await;
    let mut waiting = Client::connect(address).await;
    waiting.send(b"BLMOVE from to LEFT RIGHT 0\r\n").await;
    let mut busy = Client::connect(address).await;
    busy.send("PING\r\n".repeat(50_000).as_bytes()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    idle.reset();
    waiting.reset();
    busy.reset();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut other = Client::connect(address).await;
    other.check("PING", "+PONG\r\n").await;
    process.kill().unwrap();
    let mut errors = String::new();
    process
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut errors)
        .unwrap();
    process.wait().unwrap();
    assert_eq!(errors, "");
}
