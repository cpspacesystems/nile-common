//! Communications, including serialization, telemetry streaming, and commands. It is unlikely that
//! [`serial`] will be useful outside this crate, but should you want a standard way to serialize
//! into and from binary it is provided.
//!
//! [`serial`]: serial

pub mod commands;
pub mod serial;
pub mod stream;
