//! Starts the server. Usage: `mini-redis [address]`, default `127.0.0.1:6380`.

use std::{env, io};

use tokio::{net::TcpListener, signal};

const DEFAULT_ADDRESS: &str = "127.0.0.1:6380";

#[tokio::main]
async fn main() -> io::Result<()> {
    let address = env::args()
        .nth(1)
        .unwrap_or_else(|| DEFAULT_ADDRESS.to_owned());
    let listener = TcpListener::bind(&address).await?;
    println!("mini-redis listening on {}", listener.local_addr()?);

    tokio::select! {
        () = mini_redis::server::run(listener) => {}
        result = signal::ctrl_c() => {
            result?;
            println!("shutting down");
        }
    }
    Ok(())
}
