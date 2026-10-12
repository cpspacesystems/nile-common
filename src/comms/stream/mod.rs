//! Continuous and near real time value streaming.
//!
//! The format of this streaming is all in the [`raw`] module, which includes the [`Dec`] and
//! [`Value`] types, the format and actual data of values sent over a [`Stream`] respectively.
//!
//! The [`client`] and [`server`] modules are wrappers over a [`Stream`] from [`raw`] which provide
//! a scheme for connectivity.
//!
//! To use streams from this crate you probably want to use either a [`StreamClient`] or
//! [`StreamServer`] and then "serialize" your values into [`Dec`] formats and [`Value`] values to
//! be sent or received periodically. In the case of [`StreamClient`] you will more likely need to
//! set up ways to handle varying kinds of information in the [`Dec`]/[`Value`] format/data scheme.
//!
//! [`raw`]: raw
//! [`client`]: client
//! [`server`]: server
//! [`Dec`]: raw::Dec
//! [`Value`]: raw::Value
//! [`Stream`]: raw::Stream
//! [`StreamClient`]: client::StreamClient
//! [`StreamServer`]: server::StreamServer

pub mod client;
pub mod raw;
pub mod server;
pub mod value_record;
