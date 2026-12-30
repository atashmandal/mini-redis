//! A small in-memory key-value server that speaks the Redis protocol (RESP2).
//!
//! A request flows through three modules: [`resp`] turns bytes into arguments,
//! [`command`] turns arguments into a reply, and [`server`] handles the sockets.

pub mod command;
pub mod resp;
pub mod server;
