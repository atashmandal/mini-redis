//! Turns parsed arguments into a command, and runs the commands that use the store.

use std::{error::Error, fmt, time::Duration};

use bytes::Bytes;

use crate::{
    resp::Reply,
    store::{Condition, End, Expiry, ListMove, Store, StoreError, TimeToLive, parse_integer},
};

/// How many bytes of an unknown name to repeat back in the error.
const MAX_SHOWN_NAME: usize = 128;

/// Every command name, used to tell a wrong argument count from an unknown command.
const NAMES: [&str; 31] = [
    "bgrewriteaof",
    "blmove",
    "dbsize",
    "decr",
    "decrby",
    "del",
    "echo",
    "exists",
    "expire",
    "get",
    "incr",
    "incrby",
    "llen",
    "lmove",
    "lpop",
    "lpush",
    "lrange",
    "lrem",
    "persist",
    "pexpire",
    "pexpireat",
    "ping",
    "pttl",
    "publish",
    "quit",
    "rpop",
    "rpush",
    "set",
    "subscribe",
    "ttl",
    "type",
];

/// A valid command, ready to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Checks the connection, with an optional message to send back.
    Ping(Option<Bytes>),
    /// Closes the connection.
    Quit,
    /// Starts receiving messages from these channels.
    Subscribe(Vec<Bytes>),
    /// Stops receiving messages from these channels, or from all if empty.
    Unsubscribe(Vec<Bytes>),
    /// Sends a message to a channel.
    Publish {
        /// The channel to send to.
        channel: Bytes,
        /// The message.
        payload: Bytes,
    },
    /// Moves an item between lists, waiting for one if there is none.
    BlockingMove {
        /// What to move.
        action: ListMove,
        /// How long to wait, or `None` to wait for ever.
        timeout: Option<Duration>,
    },
    /// Shortens the append-only log in the background.
    RewriteLog,
    /// Sends the message back.
    Echo(Bytes),
    /// Reads or changes the store.
    Data(DataCommand),
}

/// A command that only needs the store.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(
    missing_docs,
    reason = "each variant is the Redis command of the same name"
)]
pub enum DataCommand {
    Get(Bytes),
    Set {
        key: Bytes,
        value: Bytes,
        expiry: Option<Expiry>,
        condition: Option<Condition>,
    },
    Del(Vec<Bytes>),
    Exists(Vec<Bytes>),
    IncrBy(Bytes, i64),
    Expire(Bytes, Expiry),
    Persist(Bytes),
    Ttl(Bytes),
    PTtl(Bytes),
    Push(End, Bytes, Vec<Bytes>),
    Pop(End, Bytes),
    LRange(Bytes, i64, i64),
    LLen(Bytes),
    LMove(ListMove),
    LRem(Bytes, i64, Bytes),
    Type(Bytes),
    DbSize,
}

/// A request that is well formed but is not a valid command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandError {
    /// The command does not exist.
    Unknown(String),
    /// The command was given too many or too few arguments.
    WrongArgCount(&'static str),
    /// The options do not make sense together.
    Syntax,
    /// An argument should be a whole number.
    NotInteger,
    /// The time to wait is not a number that can be used.
    InvalidTimeout,
    /// The time to wait is below zero.
    NegativeTimeout,
    /// The expiry is zero, negative or too far away.
    InvalidExpiry(&'static str),
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown(name) => write!(f, "unknown command '{name}'"),
            Self::WrongArgCount(name) => {
                write!(f, "wrong number of arguments for '{name}' command")
            }
            Self::Syntax => f.write_str("syntax error"),
            Self::NotInteger => f.write_str("value is not an integer or out of range"),
            Self::InvalidTimeout => f.write_str("timeout is not a float or out of range"),
            Self::NegativeTimeout => f.write_str("timeout is negative"),
            Self::InvalidExpiry(name) => write!(f, "invalid expire time in '{name}' command"),
        }
    }
}

impl Error for CommandError {}

impl Command {
    /// Builds a command from its arguments, the first being its name.
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] if the name or arguments are not valid.
    pub fn from_args(args: &[Bytes]) -> Result<Self, CommandError> {
        let Some((name, args)) = args.split_first() else {
            return Err(CommandError::Unknown(String::new()));
        };
        let data = match (name.to_ascii_lowercase().as_slice(), args) {
            (b"ping", []) => return Ok(Self::Ping(None)),
            (b"ping", [message]) => return Ok(Self::Ping(Some(message.clone()))),
            (b"echo", [message]) => return Ok(Self::Echo(message.clone())),
            (b"quit", _) => return Ok(Self::Quit),
            (b"subscribe", [_, ..]) => return Ok(Self::Subscribe(args.to_vec())),
            (b"unsubscribe", _) => return Ok(Self::Unsubscribe(args.to_vec())),
            (b"publish", [channel, payload]) => {
                return Ok(Self::Publish {
                    channel: channel.clone(),
                    payload: payload.clone(),
                });
            }
            (b"blmove", [source, destination, from, to, timeout]) => {
                return Ok(Self::BlockingMove {
                    action: list_move(source, destination, from, to)?,
                    timeout: wait_time(timeout)?,
                });
            }
            (b"bgrewriteaof", []) => return Ok(Self::RewriteLog),

            (b"get", [key]) => DataCommand::Get(key.clone()),
            (b"set", [key, value, options @ ..]) => parse_set(key, value, options)?,
            (b"del", [_, ..]) => DataCommand::Del(args.to_vec()),
            (b"exists", [_, ..]) => DataCommand::Exists(args.to_vec()),
            (b"incr", [key]) => DataCommand::IncrBy(key.clone(), 1),
            (b"decr", [key]) => DataCommand::IncrBy(key.clone(), -1),
            (b"incrby", [key, by]) => DataCommand::IncrBy(key.clone(), integer(by)?),
            (b"decrby", [key, by]) => {
                let by = integer(by)?.checked_neg().ok_or(CommandError::NotInteger)?;
                DataCommand::IncrBy(key.clone(), by)
            }
            (b"expire", [key, seconds]) => {
                let ms = seconds_to_ms(integer(seconds)?, "expire")?;
                DataCommand::Expire(key.clone(), Expiry::In(ms))
            }
            (b"pexpire", [key, ms]) => DataCommand::Expire(key.clone(), Expiry::In(integer(ms)?)),
            (b"pexpireat", [key, at]) => DataCommand::Expire(key.clone(), Expiry::At(integer(at)?)),
            (b"persist", [key]) => DataCommand::Persist(key.clone()),
            (b"ttl", [key]) => DataCommand::Ttl(key.clone()),
            (b"pttl", [key]) => DataCommand::PTtl(key.clone()),
            (b"lpush", [key, items @ ..]) if !items.is_empty() => {
                DataCommand::Push(End::Left, key.clone(), items.to_vec())
            }
            (b"rpush", [key, items @ ..]) if !items.is_empty() => {
                DataCommand::Push(End::Right, key.clone(), items.to_vec())
            }
            (b"lpop", [key]) => DataCommand::Pop(End::Left, key.clone()),
            (b"rpop", [key]) => DataCommand::Pop(End::Right, key.clone()),
            (b"lrange", [key, start, stop]) => {
                DataCommand::LRange(key.clone(), integer(start)?, integer(stop)?)
            }
            (b"llen", [key]) => DataCommand::LLen(key.clone()),
            (b"lmove", [source, destination, from, to]) => {
                DataCommand::LMove(list_move(source, destination, from, to)?)
            }
            (b"lrem", [key, limit, item]) => {
                DataCommand::LRem(key.clone(), integer(limit)?, item.clone())
            }
            (b"type", [key]) => DataCommand::Type(key.clone()),
            (b"dbsize", []) => DataCommand::DbSize,

            (name_lower, _) => {
                let known = NAMES.iter().find(|n| n.as_bytes() == name_lower);
                return Err(known.map_or_else(
                    || CommandError::Unknown(shown_name(name)),
                    |name| CommandError::WrongArgCount(name),
                ));
            }
        };
        Ok(Self::Data(data))
    }
}

/// Decodes a name for use in an error message, shortening a very long one.
pub(crate) fn shown_name(name: &[u8]) -> String {
    String::from_utf8_lossy(&name[..name.len().min(MAX_SHOWN_NAME)]).into_owned()
}

fn integer(arg: &Bytes) -> Result<i64, CommandError> {
    parse_integer(arg).ok_or(CommandError::NotInteger)
}

fn list_move(
    source: &Bytes,
    destination: &Bytes,
    from: &Bytes,
    to: &Bytes,
) -> Result<ListMove, CommandError> {
    let end = |arg: &Bytes| match arg.to_ascii_lowercase().as_slice() {
        b"left" => Ok(End::Left),
        b"right" => Ok(End::Right),
        _ => Err(CommandError::Syntax),
    };
    Ok(ListMove {
        source: source.clone(),
        destination: destination.clone(),
        from: end(from)?,
        to: end(to)?,
    })
}

/// Parses a time to wait in seconds, which may have a fraction. Zero means for ever.
fn wait_time(arg: &Bytes) -> Result<Option<Duration>, CommandError> {
    let seconds: f64 = std::str::from_utf8(arg)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or(CommandError::InvalidTimeout)?;
    if seconds < 0.0 {
        return Err(CommandError::NegativeTimeout);
    }
    let time = Duration::try_from_secs_f64(seconds).map_err(|_| CommandError::InvalidTimeout)?;
    Ok((!time.is_zero()).then_some(time))
}

fn seconds_to_ms(seconds: i64, command: &'static str) -> Result<i64, CommandError> {
    seconds
        .checked_mul(1000)
        .ok_or(CommandError::InvalidExpiry(command))
}

fn parse_set(key: &Bytes, value: &Bytes, options: &[Bytes]) -> Result<DataCommand, CommandError> {
    let mut expiry = None;
    let mut condition = None;
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let option = option.to_ascii_lowercase();
        let repeated = match option.as_slice() {
            b"nx" => condition.replace(Condition::Missing).is_some(),
            b"xx" => condition.replace(Condition::Exists).is_some(),
            b"ex" | b"px" | b"pxat" => {
                let number = integer(options.next().ok_or(CommandError::Syntax)?)?;
                if number <= 0 {
                    return Err(CommandError::InvalidExpiry("set"));
                }
                let new = match option.as_slice() {
                    b"ex" => Expiry::In(seconds_to_ms(number, "set")?),
                    b"px" => Expiry::In(number),
                    _ => Expiry::At(number),
                };
                expiry.replace(new).is_some()
            }
            _ => return Err(CommandError::Syntax),
        };
        if repeated {
            return Err(CommandError::Syntax);
        }
    }
    Ok(DataCommand::Set {
        key: key.clone(),
        value: value.clone(),
        expiry,
        condition,
    })
}

impl DataCommand {
    /// Returns whether the command can change data.
    #[must_use]
    pub fn is_write(&self) -> bool {
        match self {
            Self::Set { .. }
            | Self::Del(_)
            | Self::IncrBy(..)
            | Self::Expire(..)
            | Self::Persist(_)
            | Self::Push(..)
            | Self::Pop(..)
            | Self::LMove(_)
            | Self::LRem(..) => true,
            Self::Get(_)
            | Self::Exists(_)
            | Self::Ttl(_)
            | Self::PTtl(_)
            | Self::LRange(..)
            | Self::LLen(_)
            | Self::Type(_)
            | Self::DbSize => false,
        }
    }

    /// Returns whether the command can store more data than before.
    #[must_use]
    pub fn may_grow(&self) -> bool {
        matches!(self, Self::Set { .. } | Self::IncrBy(..) | Self::Push(..))
    }

    /// Runs the command.
    ///
    /// Commands on several keys handle them one at a time, so another client may
    /// see some of them changed before the rest.
    #[must_use]
    pub fn execute(self, store: &Store) -> Reply {
        self.try_execute(store)
            .unwrap_or_else(|error| store_error(&error))
    }

    fn try_execute(self, store: &Store) -> Result<Reply, StoreError> {
        Ok(match self {
            Self::Get(key) => bulk_or_null(store.get(&key)?),
            Self::Set {
                key,
                value,
                expiry,
                condition,
            } => {
                if store.set(&key, &value, expiry, condition) {
                    Reply::Simple("OK")
                } else {
                    Reply::Null
                }
            }
            Self::Del(keys) => count(keys.iter().filter(|key| store.delete(key)).count()),
            Self::Exists(keys) => count(keys.iter().filter(|key| store.exists(key)).count()),
            Self::IncrBy(key, by) => Reply::Integer(store.increment(&key, by)?),
            Self::Expire(key, expiry) => Reply::Integer(store.expire(&key, expiry).into()),
            Self::Persist(key) => Reply::Integer(store.persist(&key).into()),
            // Redis rounds to the nearest second.
            Self::Ttl(key) => time_left(store.time_to_live(&key), |ms| (ms + 500) / 1000),
            Self::PTtl(key) => time_left(store.time_to_live(&key), |ms| ms),
            Self::Push(end, key, items) => count(store.push(&key, end, &items)?),
            Self::Pop(end, key) => bulk_or_null(store.pop(&key, end)?),
            Self::LRange(key, start, stop) => {
                let items = store.range(&key, start, stop)?;
                Reply::Array(items.into_iter().map(Reply::Bulk).collect())
            }
            Self::LMove(action) => bulk_or_null(store.list_move(&action)?),
            Self::LRem(key, limit, item) => count(store.list_remove(&key, limit, &item)?),
            Self::LLen(key) => count(store.list_len(&key)?),
            Self::Type(key) => Reply::Simple(store.type_name(&key)),
            Self::DbSize => count(store.len()),
        })
    }
}

/// Converts a store error to a reply.
pub(crate) fn store_error(error: &StoreError) -> Reply {
    let code = match error {
        StoreError::WrongType => "WRONGTYPE",
        StoreError::NotInteger | StoreError::Overflow => "ERR",
    };
    Reply::Error(format!("{code} {error}"))
}

fn bulk_or_null(value: Option<Bytes>) -> Reply {
    value.map_or(Reply::Null, Reply::Bulk)
}

/// Converts a count to a reply.
pub(crate) fn count(n: usize) -> Reply {
    Reply::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

fn time_left(ttl: TimeToLive, unit: impl Fn(i64) -> i64) -> Reply {
    Reply::Integer(match ttl {
        TimeToLive::Missing => -2,
        TimeToLive::Forever => -1,
        // Half the range, so that rounding cannot overflow.
        TimeToLive::Remaining(ms) => unit(i64::try_from(ms).unwrap_or(i64::MAX).min(i64::MAX / 2)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(line: &str) -> Result<Command, CommandError> {
        let args: Vec<Bytes> = line
            .split_whitespace()
            .map(|word| Bytes::copy_from_slice(word.as_bytes()))
            .collect();
        Command::from_args(&args)
    }

    #[test]
    fn names_ignore_case() {
        assert_eq!(parse("pInG"), Ok(Command::Ping(None)));
    }

    #[test]
    fn wrong_argument_counts_name_the_command() {
        for (line, name) in [
            ("ECHO", "echo"),
            ("ECHO a b", "echo"),
            ("PING a b", "ping"),
            ("SET k", "set"),
            ("LPUSH k", "lpush"),
            ("SUBSCRIBE", "subscribe"),
        ] {
            assert_eq!(
                parse(line),
                Err(CommandError::WrongArgCount(name)),
                "{line}"
            );
        }
    }

    #[test]
    fn every_listed_name_is_a_real_command() {
        for name in NAMES {
            let parses = [
                "",
                " 1",
                " 1 2",
                " 1 2 3",
                " 1 2 LEFT right",
                " 1 2 LEFT right 0",
            ]
            .iter()
            .any(|args| parse(&format!("{name}{args}")).is_ok());
            assert!(parses, "{name}");
        }
    }

    #[test]
    fn unknown_command_is_named_and_shortened() {
        assert_eq!(parse("NOPE"), Err(CommandError::Unknown("NOPE".to_owned())));
        assert_eq!(
            parse(&"x".repeat(10_000)),
            Err(CommandError::Unknown("x".repeat(128)))
        );
    }

    #[test]
    fn wait_times() {
        let parse = |text: &'static str| wait_time(&Bytes::from_static(text.as_bytes()));
        assert_eq!(parse("0"), Ok(None));
        assert_eq!(parse("0.25"), Ok(Some(Duration::from_millis(250))));
        assert_eq!(parse("-1"), Err(CommandError::NegativeTimeout));
        for bad in ["", "x", "nan", "inf", "1e300"] {
            assert_eq!(parse(bad), Err(CommandError::InvalidTimeout), "{bad:?}");
        }
    }

    #[test]
    fn repeated_or_conflicting_set_options_are_errors() {
        for line in [
            "SET k v NX XX",
            "SET k v EX 1 PX 1",
            "SET k v EX",
            "SET k v ZZ",
        ] {
            assert_eq!(parse(line), Err(CommandError::Syntax), "{line}");
        }
    }
}
