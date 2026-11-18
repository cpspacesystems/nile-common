//! Server host for streams which listens for connections. This setup does not support receiving
//! from clients.

use crate::{
    comms::stream::raw::{self, Dec, DecHandle, Stream, StreamError, StreamObject, Value},
    log, time,
};
use std::{
    io,
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::{Arc, Mutex, RwLock, mpsc},
    thread,
    time::Duration,
};

const TAG: &'static str = "Stream Server";

const TCP_TIMEOUT: Duration = Duration::from_millis(10);
const RECV_PERIOD: Duration = Duration::from_millis(20);

/// A server which hosts a one way stream, in which it may publish stream events to many clients.
/// This server accepts TCP connections over the address it is created with. Pings from clients are
/// pinged back.
///
/// This server keeps a record of [`Declaration`]s to for a "prelude" which can be sent to new
/// connections to avoid [`ValueUpdate`]s being undeserializeable. This system _does not_ however
/// send the current [`Value`]s to new connections, the "prelude" will only define the format of
/// these [`Value`]s.
///
/// [`Declaration`]: raw::Declaration
/// [`Value`]: Value
/// [`ValueUpdate`]: raw::ValueUpdate
#[derive(Clone)]
pub struct StreamServer {
    main_stream: raw::SyncStream<()>,
    senders: Arc<Mutex<Vec<mpsc::Sender<StreamObject<'static>>>>>,
    connection_prelude: Arc<RwLock<Vec<StreamObject<'static>>>>,
}

impl log::Target for StreamServer {
    fn log(&self, msg: &log::Message) -> io::Result<()> {
        let object = StreamObject::LogMessage(msg.to_static());
        self.send_object(object)
            .map_err(|e| io::Error::other(format!("{}", e)))
    }
}

impl StreamServer {
    /// Declare a value to all connected clients.
    pub fn declare(&self, name: String, format: Dec) -> Result<DecHandle, StreamError> {
        let (object, dec_handle) = match self.main_stream.write() {
            Ok(mut s) => s.make_declare(name.clone(), format)?,

            Err(e) => {
                return Err(StreamError::IOError(io::Error::other(format!(
                    "Could not acquire write lock: {}",
                    e
                ))));
            }
        };

        match self.connection_prelude.write() {
            Ok(mut v) => v.push(object.clone()),
            Err(e) => {
                return Err(StreamError::IOError(io::Error::other(format!(
                    "Could not acquire write lock: {}",
                    e
                ))));
            }
        };

        self.send_object(object)?;
        info!(TAG, "Declared '{}' (Handle: {})", name, dec_handle);
        Ok(dec_handle)
    }

    /// Undeclare a value for all connected clients. This function appends the undeclaration to the
    /// prelude, rather then remove the associated declaration from the prelude.
    pub fn undeclare(&self, dec_handle: DecHandle) -> Result<(), StreamError> {
        let object = match self.main_stream.write() {
            Ok(mut s) => s.make_undeclare(dec_handle)?,

            Err(e) => {
                return Err(StreamError::IOError(io::Error::other(format!(
                    "Could not acquire write lock: {}",
                    e
                ))));
            }
        };

        match self.connection_prelude.write() {
            Ok(mut v) => v.push(object.clone()),
            Err(e) => {
                return Err(StreamError::IOError(io::Error::other(format!(
                    "Could not acquire write lock: {}",
                    e
                ))));
            }
        };

        self.send_object(object)?;
        debug!(TAG, "Undeclared (Handle: {})", dec_handle);
        Ok(())
    }

    /// Update a value for all connected clients.
    pub fn update(&self, dec_handle: DecHandle, value: Value) -> Result<(), StreamError> {
        let object = match self.main_stream.write() {
            Ok(mut s) => s.make_update(dec_handle, value)?,

            Err(e) => {
                return Err(StreamError::IOError(io::Error::other(format!(
                    "Could not acquire write lock: {}",
                    e
                ))));
            }
        };

        self.send_object(object)?;
        Ok(())
    }

    /// Send a [`StreamObject`] to all connected clients.
    ///
    /// [`StreamObject`]: StreamObject
    fn send_object(&self, object: StreamObject<'static>) -> Result<(), StreamError> {
        let mut senders = match self.senders.lock() {
            Ok(senders) => senders,
            Err(_) => {
                error!(TAG, "Could not lock senders list!");
                return Err(StreamError::IOError(io::Error::other("Mutex poisoned")));
            }
        };

        // Going in reverse to more easily remove elements
        for i in (0..senders.len()).rev() {
            let sender = senders.get_mut(i).unwrap();

            if let Err(_) = sender.send(object.clone()) {
                // If we don't remove bad channels, we hang the whole server once a client
                // disconnects, as the thread exits and the channel's receiver drops
                if sender.is_disconnected() {
                    senders.remove(i);
                } else {
                    warning!(TAG, "Channel failed to send and is not disconnected!");
                }
            }
        }

        Ok(())
    }

    /// Bind an address and start listening for clients.
    pub fn bind_and_start<A>(path: A) -> io::Result<StreamServer>
    where
        A: ToSocketAddrs,
    {
        let listener = TcpListener::bind(path)?;
        let addr = listener.local_addr()?;

        let senders = Arc::new(Mutex::new(Vec::new()));
        let connection_prelude = Arc::new(RwLock::new(Vec::new()));

        let thread_senders = senders.clone();
        let thread_prelude = connection_prelude.clone();

        info!(TAG, "Server listening on {}", addr);

        let _ = thread::Builder::new()
            .name(format!("Stream server on {addr}"))
            .spawn(move || {
                let senders = thread_senders;
                let connection_prelude = thread_prelude;
                listen(listener, connection_prelude, senders);
            })?;

        Ok(StreamServer {
            main_stream: Arc::new(RwLock::new(Stream::new(()))),
            senders,
            connection_prelude,
        })
    }
}

/// Listen, using the given [`TcpListener`], for new clients, appending a [`mpsc::Sender`] to the
/// given [`Vec`] (wrapped in all the sync goodies) for sending [`StreamObject`]s to.
///
/// [`Vec`]: Vec
/// [`TcpListener`]: TcpListener
/// [`StreamObject`]: StreamObject
/// [`mpsc::Sender`]: mpsc::Sender
fn listen(
    listener: TcpListener,
    prelude: Arc<RwLock<Vec<StreamObject<'static>>>>,
    senders: Arc<Mutex<Vec<mpsc::Sender<StreamObject<'static>>>>>,
) {
    for s in listener.incoming() {
        let stream = match s {
            Ok(stream) => stream,
            Err(e) => {
                critical!(
                    TAG,
                    "Could not accept incoming connected, stopping listener! {}",
                    e
                );
                break;
            }
        };

        let mut v = match senders.lock() {
            Ok(v) => v,
            Err(e) => {
                error!(
                    TAG,
                    "Could not lock senders list connecting to new client: {e}"
                );

                continue;
            }
        };

        let sender = match spawn_handler(prelude.clone(), stream) {
            Ok(s) => s,
            Err(e) => {
                error!(TAG, "Failed to spawn handler for new client: {e}");
                continue;
            }
        };

        v.push(sender);
    }
}

/// Spawn a handler thread for the given [`TcpStream`], returning a [`mpsc::Sender`] with which to
/// send [`StreamObject`]s to the client.
///
/// [`TcpStream`]: TcpStream
/// [`StreamObject`]: StreamObject
/// [`mpsd::Sender`]: mpsd::Sender
fn spawn_handler(
    prelude: Arc<RwLock<Vec<StreamObject<'static>>>>,
    stream: TcpStream,
) -> io::Result<mpsc::Sender<StreamObject<'static>>> {
    let addr = stream.peer_addr()?;
    let tag = format!("Thread for {addr}");
    let (tx, rx) = mpsc::channel();

    stream.set_read_timeout(Some(TCP_TIMEOUT))?;
    stream.set_write_timeout(Some(TCP_TIMEOUT))?;

    let mut stream = Stream::new(stream);

    if let Ok(pre) = prelude.read() {
        for obj in pre.iter() {
            if let Err(e) = stream.send_object(obj) {
                error!(&tag, "Failed to send prelude object: {}", e)
            }
        }
    } else {
        error!(&tag, "Failed to lock prelude for reading")
    }

    let _ = thread::Builder::new()
        .name(format!("Thread for {addr}"))
        .spawn(move || handle_stream_client(rx, stream, tag))?;

    Ok(tx)
}

/// Handle an individual connection to a client, given a [`mpsc::Receiver`] for [`StreamObject`]s
/// which will be forwarded to the client. Logs will be make with the given `tag`. This function
/// responds to pings from clients with a ping back.
///
/// [`StreamObject`]: StreamObject
/// [`mpsc::Receiver`]: mpsc::Receiver
fn handle_stream_client(
    rx: mpsc::Receiver<StreamObject>,
    mut stream: Stream<TcpStream>,
    tag: String,
) {
    info!(&tag, "Connected to client {}", tag);

    let mut last_recv = match time::MonoTime::now() {
        Err(e) => {
            critical!(&tag, "Could not get time: {}! Exiting ...", e);
            return;
        }

        Ok(t) => t,
    };

    loop {
        match rx.try_recv() {
            Ok(object) => match stream.send_object(&object) {
                Ok(_) => (),

                Err(StreamError::IOError(e)) if e.kind() == io::ErrorKind::BrokenPipe => {
                    info!(&tag, "Client disconnected, exiting handler thread ...");
                    break;
                }

                Err(StreamError::IOError(e))
                    if e.kind() == io::ErrorKind::WouldBlock
                        || e.kind() == io::ErrorKind::ResourceBusy =>
                {
                    warning!(TAG, "Failed to send stream object: {}", e);
                    warning!(
                        TAG,
                        "The likely cause of this is a timeout being triggered."
                    );
                    warning!(TAG, "Retrying...");

                    for i in 1..=10 {
                        warning!(TAG, "Retry {}...", i);

                        if let Ok(_) = stream.send_object(&object) {
                            warning!(TAG, "Succeded!");
                            continue;
                        }
                    }

                    warning!(TAG, "Giving up! Escalating to an error!");
                    critical!(TAG, "Could not send object to client: {}", e);
                    break;
                }

                Err(e) => {
                    critical!(&tag, "Failed to send object to client: {}", e);
                    break;
                }
            },

            Err(mpsc::TryRecvError::Empty) => {}

            Err(mpsc::TryRecvError::Disconnected) => {
                info!(
                    &tag,
                    "Client channel disconnected, exiting handler thread ..."
                );
                break;
            }
        }

        if last_recv.since().unwrap_or_default() >= RECV_PERIOD {
            match stream.next_event() {
                Ok(None) => {}

                Ok(Some(raw::StreamEvent::Ping(time))) => {
                    if let Err(e) = stream.send_object(&raw::StreamObject::Ping(time)) {
                        error!(&tag, "Failed to ping back client: {}", e);
                    }
                }

                Ok(Some(_)) => {
                    warning!(&tag, "Client tried to send an event, it will be ignored",);
                }

                Err(StreamError::IOError(e)) => {
                    if e.kind() == io::ErrorKind::ConnectionReset
                        || e.kind() == io::ErrorKind::ConnectionAborted
                    {
                        info!(&tag, "Client disconnected");
                        break;
                    }

                    error!(&tag, "I/O Error reading stream: {}", e)
                }

                Err(e) => {
                    // We could probably continue here but something about the client state is clearly
                    // wrong so it would be best not to
                    critical!(&tag, "Malformed data on client stream: {}!", e);
                    break;
                }
            }

            last_recv = match time::MonoTime::now() {
                Err(e) => {
                    critical!(&tag, "Could not get time: {}! Exiting ...", e);
                    return;
                }

                Ok(t) => t,
            };
        }
    }

    info!(&tag, "Closing connection for client and exiting thread");

    if let Err(e) = stream.stream.shutdown(std::net::Shutdown::Both) {
        error!(TAG, "Failed to shut down TCP stream: {}", e);
    }
}
