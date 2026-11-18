//! Client for connecting to [`StreamServer`]s, which does not support sending objects over stream
//! and can only receive.
//!
//! [`StreamServer`]: crate::comms::stream::server::StreamServer

use crate::{
    comms::stream::raw::{Dec, DecHandle, Stream, StreamError, StreamEvent, StreamObject},
    log::Message,
    rw_tracking::{ByteQuantity, ByteRate, RWTrack},
    time::MonoTime,
};
use std::{
    borrow::Cow,
    io,
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

const TAG: &'static str = "Stream Client";
const TCP_CONNECT_TIMEOUT: Duration = Duration::from_millis(100);
const TCP_TIMEOUT: Duration = Duration::from_millis(2);
const DEFAULT_TRACK_SAMPLES: usize = 64;

/// A simple wrapper over [`Stream`] which plugs in a [`TcpStream`]. This wrapper hides
/// functionality which would send events in order to make inter-op with [`StreamServer`]s less
/// error-prone.
///
/// [`Stream`]: Stream
/// [`TcpStream`]: TcpStream
/// [`StreamServer`]: crate::comms::stream::server::StreamServer
pub struct StreamClient<const N: usize = DEFAULT_TRACK_SAMPLES> {
    conn: Stream<RWTrack<N, TcpStream>>,
    remote_tag: String,
}

impl StreamClient {
    /// Connect to the given address over TCP and start a stream over it.
    pub fn connect<A>(addr: A) -> io::Result<StreamClient>
    where
        A: ToSocketAddrs,
    {
        let stream = match addr
            .to_socket_addrs()?
            .map(|a| TcpStream::connect_timeout(&a, TCP_CONNECT_TIMEOUT))
            .find(Result::is_ok)
        {
            Some(conn) => conn?,
            None => {
                error!(TAG, "No addresses could be connected to!");
                return Err(io::Error::new(
                    io::ErrorKind::NetworkUnreachable,
                    "No addresses could be connected to!",
                ));
            }
        };

        let remote_tag = stream.peer_addr()?.to_string();

        info!(TAG, "Connected to {}", remote_tag);

        stream.set_read_timeout(Some(TCP_TIMEOUT))?;
        stream.set_write_timeout(Some(TCP_TIMEOUT))?;
        stream.set_nonblocking(true)?;

        Ok(StreamClient {
            conn: Stream::new(RWTrack::new(stream)),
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

impl<const N: usize> StreamClient<N> {
    /// Gets the total number of bytes read over TCP.
    pub fn read_total(&self) -> ByteQuantity {
        self.conn.read_total()
    }

    /// Gets the average rate of reads over TCP.
    pub fn read_rate(&self) -> ByteRate {
        self.conn.read_rate()
    }

    /// Gets the total number of bytes write over TCP.
    pub fn write_total(&self) -> ByteQuantity {
        self.conn.write_total()
    }

    /// Gets the average rate of writes over TCP.
    pub fn write_rate(&self) -> ByteRate {
        self.conn.write_rate()
    }
}
