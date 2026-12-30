//! A tiny client for testing the server over real TCP connections.
#![allow(dead_code, reason = "each test file uses only some helpers")]

use std::{net::SocketAddr, sync::Arc, time::Duration};

use shardis::store::Store;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time,
};

/// Long enough for a slow machine, short enough that a hang fails the test.
const PATIENCE: Duration = Duration::from_secs(5);

/// Starts a server with an empty in-memory store.
pub async fn start() -> SocketAddr {
    serve(Arc::new(Store::in_memory(4))).await
}

pub async fn serve(store: Arc<Store>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("free port");
    let address = listener.local_addr().expect("bound address");
    tokio::spawn(shardis::server::run(listener, store));
    address
}

pub struct Client(TcpStream);

impl Client {
    pub async fn connect(address: SocketAddr) -> Self {
        let stream = TcpStream::connect(address).await.expect("server accepts");
        stream.set_nodelay(true).expect("nodelay");
        Self(stream)
    }

    pub async fn send(&mut self, bytes: &[u8]) {
        self.0.write_all(bytes).await.expect("connection open");
    }

    /// Reads exactly as many bytes as `want` and compares them.
    pub async fn expect(&mut self, want: &str) {
        self.compare("reply", want).await;
    }

    /// Sends one inline command and checks its reply.
    pub async fn check(&mut self, command: &str, want: &str) {
        self.send(format!("{command}\r\n").as_bytes()).await;
        self.compare(command, want).await;
    }

    async fn compare(&mut self, label: &str, want: &str) {
        let mut got = vec![0; want.len()];
        let mut filled = 0;
        // Stop at the first difference, so a short wrong reply is shown instead of a timeout.
        while filled < got.len() && want.as_bytes().starts_with(&got[..filled]) {
            match time::timeout(PATIENCE, self.0.read(&mut got[filled..])).await {
                Ok(Ok(n)) if n > 0 => filled += n,
                _ => break,
            }
        }
        assert_eq!(String::from_utf8_lossy(&got[..filled]), want, "{label}");
    }

    /// Skips the rest of the current reply line.
    pub async fn read_line(&mut self) {
        self.read_text_line().await;
    }

    /// Reads the rest of the current reply line, without its line break.
    pub async fn read_text_line(&mut self) -> String {
        let mut line = Vec::new();
        while !line.ends_with(b"\r\n") {
            let byte = time::timeout(PATIENCE, self.0.read_u8()).await;
            line.push(byte.expect("reply in time").expect("connection open"));
        }
        line.truncate(line.len() - 2);
        String::from_utf8(line).expect("text reply")
    }

    /// Cuts the connection without the usual goodbye, like a program that crashed.
    pub fn reset(self) {
        self.0.set_zero_linger().expect("linger");
    }

    /// Reads until the server closes the connection.
    pub async fn read_to_close(&mut self) -> String {
        let mut got = Vec::new();
        time::timeout(PATIENCE, self.0.read_to_end(&mut got))
            .await
            .expect("server closes the connection")
            .expect("clean close");
        String::from_utf8(got).expect("text reply")
    }
}
