//! Client for connecting to [`StreamServer`]s, which does not support sending objects over stream
//! and can only receive.
//!
//! [`StreamServer`]: crate::stream::server::StreamServer

use crate::{
    log::Message,
    stat::Stat,
    stream::raw::{Dec, DecHandle, Stream, StreamError, StreamEvent, ValueUpdate},
};
use std::{
    borrow::Cow,
    io,
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

const TCP_TIMEOUT: Duration = Duration::from_millis(10);

const STAT_WIDTH: usize = 32;

/// A simple wrapper over [`Stream`] which plugs in a [`TcpStream`]. This wrapper hides
/// functionality which would send events in order to make inter-op with [`StreamServer`]s less
/// error-prone.
///
/// [`Stream`]: Stream
/// [`TcpStream`]: TcpStream
/// [`StreamServer`]: crate::stream::server::StreamServer
pub struct StreamClient {
    conn: Stream<TcpStream>,
    delay_stat: Stat<STAT_WIDTH, Duration>,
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

        stream.set_read_timeout(Some(TCP_TIMEOUT))?;
        stream.set_write_timeout(Some(TCP_TIMEOUT))?;

        Ok(StreamClient {
            conn: Stream::new(stream),
            delay_stat: Stat::new(),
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

    /// Deserialize the next event off the [`StreamClient`]. This function will receive new bytes
    /// over TCP and deserialize [`StreamEvent`]s from them.
    ///
    /// [`StreamClient`]: StreamClient
    /// [`StreamEvent`]: StreamEvent
    pub fn next_event(&mut self) -> Result<Option<StreamEvent<'static>>, StreamError> {
        Ok(match self.conn.next_event()? {
            Some(StreamEvent::MessageLogged(msg)) => {
                let delay = msg.timestamp.since()?;
                self.delay_stat.add_sample(delay);

                Some(StreamEvent::MessageLogged(Message {
                    tag: Cow::Owned(format!("({}) {}", self.remote_tag, msg.tag)),
                    ..msg
                }))
            }

            event @ Some(StreamEvent::ValueUpdated(ValueUpdate { timestamp, .. })) => {
                let delay = timestamp.since()?;
                self.delay_stat.add_sample(delay);
                event
            }

            event => event,
        })
    }

    /// Get a [`Stat`] describing some information about the delays to do with when an event is sent
    /// by the server and when it is received here by the client.
    ///
    /// [`Stat`]: Stat
    pub fn delay_stats(&self) -> Stat<STAT_WIDTH, Duration> {
        self.delay_stat
    }
}
