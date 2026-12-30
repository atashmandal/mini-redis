//! Starts the server.

use std::{env, error::Error, path::PathBuf, sync::Arc};

use mini_redis::{
    server,
    store::{Eviction, MemoryLimit, Store},
};
use tokio::{net::TcpListener, signal};

const USAGE: &str = "\
Usage: mini-redis [options]

  --port <number>      port to listen on (default 6380)
  --shards <number>    how many locks to split the keys between (default 16)
  --log <file>         append-only log (default appendonly.aof)
  --no-log             keep data in memory only
  --max-memory <size>  most memory for data, such as 500kb, 100mb or 2gb (default no limit)
  --eviction <policy>  when memory is full: noeviction refuses to store more (default),
                       allkeys-lru removes keys that were not used recently";

struct Options {
    port: u16,
    shards: usize,
    log: Option<PathBuf>,
    memory: Option<MemoryLimit>,
}

/// Returns `None` if the user asked for help.
fn parse_options(mut args: impl Iterator<Item = String>) -> Result<Option<Options>, String> {
    let mut options = Options {
        port: 6380,
        shards: 16,
        log: Some(PathBuf::from("appendonly.aof")),
        memory: None,
    };
    let mut max_memory = None;
    let mut eviction = None;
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
            "--max-memory" => {
                let bytes = parse_size(&value()?);
                max_memory = Some(bytes.ok_or("--max-memory must be a size such as 100mb")?);
            }
            "--eviction" => {
                eviction = Some(match value()?.as_str() {
                    "noeviction" => Eviction::Never,
                    "allkeys-lru" => Eviction::LeastRecentlyUsed,
                    _ => return Err("--eviction must be noeviction or allkeys-lru".to_owned()),
                });
            }
            "--help" | "-h" => return Ok(None),
            _ => return Err(format!("unknown option {arg}")),
        }
    }
    options.memory = match (max_memory, eviction) {
        (Some(bytes), eviction) => Some(MemoryLimit {
            bytes,
            eviction: eviction.unwrap_or(Eviction::Never),
        }),
        (None, Some(_)) => return Err("--eviction needs --max-memory".to_owned()),
        (None, None) => None,
    };
    Ok(Some(options))
}

/// Parses a size above zero, in bytes or with a unit of kb, mb or gb.
fn parse_size(text: &str) -> Option<usize> {
    let text = text.to_ascii_lowercase();
    let units = [("kb", 1 << 10), ("mb", 1 << 20), ("gb", 1 << 30)];
    let (number, unit) = units
        .iter()
        .find_map(|(name, unit)| Some((text.strip_suffix(name)?, *unit)))
        .unwrap_or((&text, 1));
    let size = number.parse::<usize>().ok()?.checked_mul(unit)?;
    (size > 0).then_some(size)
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
    let mut store = match &options.log {
        Some(path) => Store::open(path, options.shards)?,
        None => Store::in_memory(options.shards),
    };
    if let Some(limit) = options.memory {
        store.limit_memory(limit);
    }
    let store = Arc::new(store);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(parse_size("1000"), Some(1000));
        assert_eq!(parse_size("2kb"), Some(2048));
        assert_eq!(parse_size("100MB"), Some(100 << 20));
        assert_eq!(parse_size("1gb"), Some(1 << 30));
        for bad in ["", "0", "mb", "-1", "1.5gb", "5tb", "99999999999gb"] {
            assert_eq!(parse_size(bad), None, "{bad:?}");
        }
    }
}
