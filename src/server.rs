//! Accepts clients and runs one task per connection.

use std::{io, time::Duration};

use bytes::{Bytes, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time,
};

use crate::{
    command::Command,
    resp::{self, Reply},
};

/// Serves clients until the returned future is dropped.
pub async fn run(listener: TcpListener) {
    loop {
        match listener.accept().await {
            Ok((stream, address)) => {
                tokio::spawn(async move {
                    if let Err(error) = serve_client(stream).await {
                        eprintln!("client {address}: {error}");
                    }
                });
            }
            Err(error) => {
                // Usually too many open connections. Pause so the loop does not spin.
                eprintln!("cannot accept a client: {error}");
                time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Answers one client's requests until it disconnects or breaks the protocol.
async fn serve_client(mut stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut input = BytesMut::with_capacity(4096);
    let mut output = BytesMut::new();

    while stream.read_buf(&mut input).await? > 0 {
        // One read may hold several requests, so answer them all with one write.
        let result = answer_all(&mut input, &mut output);
        stream.write_all(&output).await?;
        output.clear();
        if result.is_err() {
            break;
        }
    }
    stream.shutdown().await
}

/// Answers every complete request in `input`, adding the replies to `output`.
fn answer_all(input: &mut BytesMut, output: &mut BytesMut) -> Result<(), resp::ProtocolError> {
    loop {
        match resp::parse_request(input) {
            Ok(None) => return Ok(()),
            Ok(Some(args)) if args.is_empty() => {}
            Ok(Some(args)) => answer(&args).encode(output),
            Err(error) => {
                Reply::Error(format!("ERR Protocol error: {error}")).encode(output);
                return Err(error);
            }
        }
    }
}

fn answer(args: &[Bytes]) -> Reply {
    match Command::from_args(args) {
        Ok(command) => command.execute(),
        Err(error) => Reply::Error(format!("ERR {error}")),
    }
}
