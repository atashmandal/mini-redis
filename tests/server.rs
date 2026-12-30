//! Connection handling: framing, pipelining, errors and closing.

mod common;

use common::{Client, start};

#[tokio::test]
async fn answers_several_requests_on_one_connection() {
    let mut client = Client::connect(start().await).await;
    client.send(b"*1\r\n$4\r\nPING\r\n").await;
    client.expect("+PONG\r\n").await;
    client.send(b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n").await;
    client.expect("$2\r\nhi\r\n").await;
}

#[tokio::test]
async fn answers_a_request_sent_one_byte_at_a_time() {
    let mut client = Client::connect(start().await).await;
    for byte in b"*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n" {
        client.send(&[*byte]).await;
        tokio::task::yield_now().await;
    }
    client.expect("$2\r\nhi\r\n").await;
}

#[tokio::test]
async fn answers_pipelined_requests_in_order() {
    let mut client = Client::connect(start().await).await;
    client.send(b"PING\r\nECHO a\r\nECHO b\r\n").await;
    client.expect("+PONG\r\n$1\r\na\r\n$1\r\nb\r\n").await;
}

#[tokio::test]
async fn command_error_keeps_the_connection_open() {
    let mut client = Client::connect(start().await).await;
    client
        .check("NOPE", "-ERR unknown command 'NOPE'\r\n")
        .await;
    client.check("PING", "+PONG\r\n").await;
}

#[tokio::test]
async fn protocol_error_closes_only_that_connection() {
    let address = start().await;
    let mut bad = Client::connect(address).await;
    let mut good = Client::connect(address).await;
    bad.send(b"*x\r\n").await;
    assert_eq!(
        bad.read_to_close().await,
        "-ERR Protocol error: invalid multibulk length\r\n"
    );
    good.check("PING", "+PONG\r\n").await;
}

#[tokio::test]
async fn idle_client_does_not_block_others() {
    let address = start().await;
    let mut idle = Client::connect(address).await;
    idle.send(b"*2\r\n$4\r\nEC").await;
    Client::connect(address)
        .await
        .check("PING", "+PONG\r\n")
        .await;
}

#[tokio::test]
async fn quit_replies_ok_and_ignores_the_rest() {
    let mut client = Client::connect(start().await).await;
    client.send(b"QUIT\r\nPING\r\n").await;
    assert_eq!(client.read_to_close().await, "+OK\r\n");
}
