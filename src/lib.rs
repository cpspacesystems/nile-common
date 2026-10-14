//! Shared codebase between the NILE Stand and any interacting software. If you are looking to
//! stream telemetry and/or state information from the NILE Stand look to the [`comms::stream`]
//! module. If seeking to control the stand look to [`comms::commands`].
//!
//! If integrating into the NILE ecosystem you should use [`log`] for any and all logging. This
//! module provides a common format, as well as log streaming over [`Stream`]s (which is trivial to
//! turn into log mirroring simply by logging the message).
//!
//! [`Stream`]: comms::stream::raw::Stream
//! [`comms::stream`]: comms::stream
//! [`comms::commands`]: comms::commands
//! [`log`]: mod@log

#![feature(formatting_options)]
#![feature(mpsc_is_disconnected)]

pub const VERSION_MAJOR: u16 = 1;
pub const VERSION_MINOR: u16 = 1;
pub const VERSION_PATCH: u16 = 0;

pub fn print_info() {
    println!(
        "NILE Common Version {}.{}.{} (c) Evan Overman 2026",
        VERSION_MAJOR, VERSION_MINOR, VERSION_PATCH
    );
}

#[macro_use]
mod log_macros;

pub mod buffer_queue;
pub mod comms;
pub mod log;
pub mod remap;
pub mod rw_mirror;
pub mod rw_tracking;
pub mod stat;
pub mod time;
