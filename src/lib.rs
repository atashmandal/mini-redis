//! A small in-memory key-value server that speaks the Redis protocol (RESP2).
//!
//! A request flows through these modules:
//!
//! 1. [`server`] reads bytes from a client.
//! 2. [`resp`] turns the bytes into arguments.
//! 3. [`command`] turns the arguments into a command and runs it.
//! 4. [`store`] holds the data, and records each change in the append-only log.
//! 5. [`pubsub`] passes messages between clients.

mod aof;
pub mod command;
pub mod pubsub;
pub mod resp;
pub mod server;
pub mod store;
mod waiters;
