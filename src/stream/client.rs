//! Client for connecting to [`StreamServer`]s, which does not support sending objects over stream
//! and can only receive.
//!
//! [`StreamServer`]: crate::stream::server::StreamServer

use crate::{
    log::Message,
    stream::raw::{Dec, DecHandle, Stream, StreamError, StreamEvent, StreamObject},
    time::MonoTime,
};
use std::{
    borrow::Cow,
    io,
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

const TAG: &'static str = "Client";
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
    remote_tag: String,
}

impl StreamClient {
    /// Connect to the given address over TCP and start a stream over it.
    pub fn connect<A>(addr: A) -> io::Result<StreamClient>
    where
        A: ToSocketAddrs,
    {
        let stream = TcpStream::connect(addr)?;
        let remote_tag = stream.peer_addr()?.to_string();

        info!(TAG, "Connected to {}", remote_tag);

        stream.set_read_timeout(Some(TCP_TIMEOUT))?;
        stream.set_write_timeout(Some(TCP_TIMEOUT))?;

        Ok(StreamClient {
            conn: Stream::new(stream),
            remote_tag,
        })
    }

    /// Lookup the format [`Dec`] of a given [`DecHandle`].
    ///
    /// [`Dec`]: Dec
    /// [`DecHandle`]: DecHandle
    pub fn lookup(&self, dec_handle: DecHandle) -> Option<&Dec> {
        self.conn.lookup(dec_handle)
    }

    /// Send a ping out with the current time to the connected server.
    pub fn ping(&mut self) -> Result<(), StreamError> {
        let now = MonoTime::now()?;
        self.conn.send_object(&StreamObject::Ping(now))
    }

    /// Deserialize the next event off the [`StreamClient`]. This function will receive new bytes
    /// over TCP and deserialize [`StreamEvent`]s from them.
    ///
    /// [`StreamClient`]: StreamClient
    /// [`StreamEvent`]: StreamEvent
    pub fn next_event(&mut self) -> Result<Option<StreamEvent<'static>>, StreamError> {
        Ok(match self.conn.next_event()? {
            Some(StreamEvent::ValueDeclared(name, handle)) => {
                debug!(TAG, "Declared '{}' (Handle: {})", name.as_str(), handle);
                Some(StreamEvent::ValueDeclared(name, handle))
            }

            event @ Some(StreamEvent::ValueUndeclared(handle)) => {
                debug!(TAG, "Undeclared (Handle: {})", handle);
                event
            }

            Some(StreamEvent::MessageLogged(msg)) => Some(StreamEvent::MessageLogged(Message {
                tag: Cow::Owned(format!("({}) {}", self.remote_tag, msg.tag)),
                ..msg
            })),

            event => event,
        })
    }
}
