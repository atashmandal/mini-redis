//! Publish and subscribe.

mod common;

use common::{Client, start};

fn event(kind: &str, channel: &str, count: usize) -> String {
    format!(
        "*3\r\n${}\r\n{kind}\r\n${}\r\n{channel}\r\n:{count}\r\n",
        kind.len(),
        channel.len()
    )
}

#[tokio::test]
async fn message_reaches_only_subscribers_of_that_channel() {
    let address = start().await;
    let mut news = Client::connect(address).await;
    let mut sport = Client::connect(address).await;
    let mut publisher = Client::connect(address).await;
    news.check("SUBSCRIBE news", &event("subscribe", "news", 1))
        .await;
    sport
        .check("SUBSCRIBE sport", &event("subscribe", "sport", 1))
        .await;

    publisher.check("PUBLISH news hello", ":1\r\n").await;
    publisher.check("PUBLISH sport goal", ":1\r\n").await;
    publisher.check("PUBLISH empty x", ":0\r\n").await;

    news.expect("*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$5\r\nhello\r\n")
        .await;
    sport
        .expect("*3\r\n$7\r\nmessage\r\n$5\r\nsport\r\n$4\r\ngoal\r\n")
        .await;
}

#[tokio::test]
async fn subscriber_mode_limits_commands_until_unsubscribed() {
    let mut c = Client::connect(start().await).await;
    let both = event("subscribe", "a", 1) + &event("subscribe", "b", 2);
    c.check("SUBSCRIBE a b", &both).await;
    c.check("SUBSCRIBE a", &event("subscribe", "a", 2)).await;
    c.check("GET k", "-ERR Can't execute 'get': only SUBSCRIBE / UNSUBSCRIBE / PING / QUIT are allowed in this context\r\n").await;
    c.check("PING", "*2\r\n$4\r\npong\r\n$0\r\n\r\n").await;
    c.check("UNSUBSCRIBE a", &event("unsubscribe", "a", 1))
        .await;
    c.check("UNSUBSCRIBE", &event("unsubscribe", "b", 0)).await;
    c.check("GET k", "$-1\r\n").await;
    c.check("UNSUBSCRIBE", "*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:0\r\n")
        .await;
}

#[tokio::test]
async fn disconnected_subscriber_is_forgotten() {
    let address = start().await;
    let mut gone = Client::connect(address).await;
    gone.check("SUBSCRIBE a", &event("subscribe", "a", 1)).await;
    gone.send(b"QUIT\r\n").await;
    assert_eq!(gone.read_to_close().await, "+OK\r\n");
    Client::connect(address)
        .await
        .check("PUBLISH a x", ":0\r\n")
        .await;
}
