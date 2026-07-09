//! Client for connecting to [`StreamServer`]s, which does not support sending objects over stream
//! and can only receive.
//!
//! [`StreamServer`]: crate::stream::server::StreamServer

use crate::stream::raw::{Dec, DecHandle, Stream, StreamError, StreamEvent};
use std::{
    io,
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

const TCP_TIMEOUT: Duration = Duration::from_millis(10);

/// A simple wrapper over [`Stream`] which plugs in a [`TcpStream`]. This wrapper hides
/// functionality which would send events in order to make inter-op with [`StreamServer`]s less
/// error-prone.
///
/// [`Stream`]: Stream
/// [`TcpStream`]: TcpStream
/// [`StreamServer`]: crate::stream::server::StreamServer
pub struct StreamClient {
    conn: Stream<TcpStream>,
}

impl StreamClient {
    /// Connect to the given address over TCP and start a stream over it.
    pub fn connect<A>(addr: A) -> io::Result<StreamClient>
    where
        A: ToSocketAddrs,
    {
        let stream = TcpStream::connect(addr)?;

        stream.set_read_timeout(Some(TCP_TIMEOUT))?;
        stream.set_write_timeout(Some(TCP_TIMEOUT))?;

        Ok(StreamClient {
            conn: Stream::new(stream),
        })
    }

    /// Lookup the format [`Dec`] of a given [`DecHandle`].
    ///
    /// [`Dec`]: Dec
    /// [`DecHandle`]: DecHandle
    pub fn lookup(&self, dec_handle: DecHandle) -> Option<&Dec> {
        self.conn.lookup(dec_handle)
    }

    /// Deserialize the next event off the [`StreamClient`]. This function will receive new bytes
    /// over TCP and deserialize [`StreamEvent`]s from them.
    ///
    /// [`StreamClient`]: StreamClient
    /// [`StreamEvent`]: StreamEvent
    pub fn next_event(&mut self) -> Result<Option<StreamEvent<'static>>, StreamError> {
        self.conn.next_event()
    }
}
