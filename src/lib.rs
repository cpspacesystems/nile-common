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
