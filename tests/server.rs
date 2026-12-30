//! Tests the server over real TCP connections.

use std::{net::SocketAddr, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time,
};

async fn start() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("free port");
    let address = listener.local_addr().expect("bound address");
    tokio::spawn(mini_redis::server::run(listener));
    address
}

async fn connect(address: SocketAddr) -> TcpStream {
    let client = TcpStream::connect(address).await.expect("server accepts");
    client.set_nodelay(true).expect("nodelay");
    client
}

/// Reads exactly the wanted bytes, failing instead of hanging if they never come.
async fn expect_reply(client: &mut TcpStream, want: &[u8]) {
    let mut got = vec![0; want.len()];
    time::timeout(Duration::from_secs(5), client.read_exact(&mut got))
        .await
        .expect("reply within 5 seconds")
        .expect("connection stays open");
    assert_eq!(got, want);
}

#[tokio::test]
async fn answers_several_requests_on_one_connection() {
    let mut client = connect(start().await).await;
    client.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    expect_reply(&mut client, b"+PONG\r\n").await;
    client
        .write_all(b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n")
        .await
        .unwrap();
    expect_reply(&mut client, b"$2\r\nhi\r\n").await;
}

#[tokio::test]
async fn answers_a_request_sent_one_byte_at_a_time() {
    let mut client = connect(start().await).await;
    for byte in b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n" {
        client.write_all(&[*byte]).await.unwrap();
        tokio::task::yield_now().await;
    }
    expect_reply(&mut client, b"$2\r\nhi\r\n").await;
}

#[tokio::test]
async fn answers_pipelined_requests_in_order() {
    let mut client = connect(start().await).await;
    client
        .write_all(b"PING\r\nECHO a\r\nECHO b\r\n")
        .await
        .unwrap();
    expect_reply(&mut client, b"+PONG\r\n$1\r\na\r\n$1\r\nb\r\n").await;
}

#[tokio::test]
async fn command_error_keeps_the_connection_open() {
    let mut client = connect(start().await).await;
    client.write_all(b"NOPE\r\nPING\r\n").await.unwrap();
    expect_reply(&mut client, b"-ERR unknown command 'NOPE'\r\n+PONG\r\n").await;
}

#[tokio::test]
async fn protocol_error_closes_only_that_connection() {
    let address = start().await;
    let mut bad = connect(address).await;
    let mut good = connect(address).await;

    bad.write_all(b"*x\r\n").await.unwrap();
    let mut got = Vec::new();
    time::timeout(Duration::from_secs(5), bad.read_to_end(&mut got))
        .await
        .expect("server closes the connection")
        .unwrap();
    assert_eq!(got, b"-ERR Protocol error: invalid multibulk length\r\n");

    good.write_all(b"PING\r\n").await.unwrap();
    expect_reply(&mut good, b"+PONG\r\n").await;
}

#[tokio::test]
async fn idle_client_does_not_block_others() {
    let address = start().await;
    let mut idle = connect(address).await;
    idle.write_all(b"*2\r\n$4\r\nEC").await.unwrap();

    let mut active = connect(address).await;
    active.write_all(b"PING\r\n").await.unwrap();
    expect_reply(&mut active, b"+PONG\r\n").await;
}
