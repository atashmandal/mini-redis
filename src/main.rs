//! Starts the server.

use std::{env, error::Error, path::PathBuf, sync::Arc};

use mini_redis::{server, store::Store};
use tokio::{net::TcpListener, signal};

const USAGE: &str = "\
Usage: mini-redis [options]

  --port <number>    port to listen on (default 6380)
  --shards <number>  how many locks to split the keys between (default 16)
  --log <file>       append-only log (default appendonly.aof)
  --no-log           keep data in memory only";

struct Options {
    port: u16,
    shards: usize,
    log: Option<PathBuf>,
}

/// Returns `None` if the user asked for help.
fn parse_options(mut args: impl Iterator<Item = String>) -> Result<Option<Options>, String> {
    let mut options = Options {
        port: 6380,
        shards: 16,
        log: Some(PathBuf::from("appendonly.aof")),
    };
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--port" => {
                options.port = value()?.parse().map_err(|_| "--port must be 0 to 65535")?;
            }
            "--shards" => {
                options.shards = match value()?.parse() {
                    Ok(shards @ 1..=1024) => shards,
                    _ => return Err("--shards must be 1 to 1024".to_owned()),
                };
            }
            "--log" => options.log = Some(PathBuf::from(value()?)),
            "--no-log" => options.log = None,
            "--help" | "-h" => return Ok(None),
            _ => return Err(format!("unknown option {arg}")),
        }
    }
    Ok(Some(options))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let options = match parse_options(env::args().skip(1)) {
        Ok(Some(options)) => options,
        Ok(None) => {
            println!("{USAGE}");
            return Ok(());
        }
        Err(error) => {
            eprintln!("{error}\n\n{USAGE}");
            std::process::exit(2);
        }
    };

    // Take the port first, so that a second copy stops before it touches the log.
    // There is no password, so only accept clients on this machine.
    let listener = TcpListener::bind(("127.0.0.1", options.port)).await?;
    let store = Arc::new(match &options.log {
        Some(path) => Store::open(path, options.shards)?,
        None => Store::in_memory(options.shards),
    });
    println!(
        "mini-redis listening on {} with {} keys",
        listener.local_addr()?,
        store.len()
    );

    tokio::select! {
        () = server::run(listener, Arc::clone(&store)) => {}
        result = signal::ctrl_c() => result?,
    }
    println!("saving and shutting down");
    store.flush_log();
    Ok(())
}
