//! Turns parsed arguments into a command, and a command into a reply.

use std::{error::Error, fmt};

use bytes::Bytes;

use crate::resp::Reply;

/// How many bytes of an unknown name to repeat back in the error.
const MAX_SHOWN_NAME: usize = 128;

/// A valid command, ready to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Replies `PONG`, or with the message if there is one.
    Ping(Option<Bytes>),
    /// Replies with the message.
    Echo(Bytes),
}

/// A request that is well formed but is not a valid command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandError {
    /// The command does not exist.
    Unknown(String),
    /// The command was given too many or too few arguments.
    WrongArgCount(&'static str),
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown(name) => write!(f, "unknown command '{name}'"),
            Self::WrongArgCount(name) => {
                write!(f, "wrong number of arguments for '{name}' command")
            }
        }
    }
}

impl Error for CommandError {}

impl Command {
    /// Builds a command from its arguments, the first being its name.
    ///
    /// # Errors
    ///
    /// Returns a [`CommandError`] if the name is unknown or the argument count is wrong.
    pub fn from_args(args: &[Bytes]) -> Result<Self, CommandError> {
        let (name, args) = args
            .split_first()
            .map_or((&[][..], args), |(n, a)| (&n[..], a));
        match name.to_ascii_uppercase().as_slice() {
            b"PING" => match args {
                [] => Ok(Self::Ping(None)),
                [message] => Ok(Self::Ping(Some(message.clone()))),
                _ => Err(CommandError::WrongArgCount("ping")),
            },
            b"ECHO" => match args {
                [message] => Ok(Self::Echo(message.clone())),
                _ => Err(CommandError::WrongArgCount("echo")),
            },
            _ => {
                let shown = &name[..name.len().min(MAX_SHOWN_NAME)];
                let shown = String::from_utf8_lossy(shown).into_owned();
                Err(CommandError::Unknown(shown))
            }
        }
    }

    /// Runs the command.
    #[must_use]
    pub fn execute(self) -> Reply {
        match self {
            Self::Ping(None) => Reply::Simple("PONG"),
            Self::Ping(Some(message)) | Self::Echo(message) => Reply::Bulk(message),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&'static str]) -> Result<Reply, String> {
        let args: Vec<Bytes> = args
            .iter()
            .map(|s| Bytes::from_static(s.as_bytes()))
            .collect();
        Command::from_args(&args)
            .map(Command::execute)
            .map_err(|e| e.to_string())
    }

    #[test]
    fn ping_replies_pong_or_its_message() {
        assert_eq!(run(&["PING"]), Ok(Reply::Simple("PONG")));
        assert_eq!(
            run(&["PING", "hi"]),
            Ok(Reply::Bulk(Bytes::from_static(b"hi")))
        );
    }

    #[test]
    fn echo_replies_with_its_message() {
        assert_eq!(
            run(&["ECHO", "hi"]),
            Ok(Reply::Bulk(Bytes::from_static(b"hi")))
        );
    }

    #[test]
    fn names_ignore_case() {
        assert_eq!(run(&["pInG"]), Ok(Reply::Simple("PONG")));
    }

    #[test]
    fn wrong_argument_counts_are_errors() {
        let echo = Err("wrong number of arguments for 'echo' command".to_owned());
        assert_eq!(run(&["ECHO"]), echo);
        assert_eq!(run(&["ECHO", "a", "b"]), echo);
        assert_eq!(
            run(&["PING", "a", "b"]),
            Err("wrong number of arguments for 'ping' command".to_owned())
        );
    }

    #[test]
    fn unknown_command_is_named_and_shortened() {
        assert_eq!(run(&["NOPE"]), Err("unknown command 'NOPE'".to_owned()));
        let long = Bytes::from(vec![b'x'; 10_000]);
        assert_eq!(
            Command::from_args(&[long]),
            Err(CommandError::Unknown("x".repeat(128)))
        );
    }
}
