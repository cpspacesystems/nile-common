//! Server host for streams which listens for connections. This setup does not support receiving
//! from clients.

use crate::{
    log,
    stream::raw::{self, Dec, DecHandle, Stream, StreamError, StreamObject, Value},
};
use std::{
    io,
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::{Arc, Mutex, mpsc},
    thread,
};

const TAG: &'static str = "Stream Server";

/// A server which hosts a one way stream, in which it may publish stream events to many clients.
/// This server accepts TCP connections over the address it is created with.
///
/// This server cannot inform new clients of past declarations, so it will be up to consumer code to
/// do so.
pub struct StreamServer {
    main_stream: raw::Stream<()>,
    senders: Arc<Mutex<Vec<mpsc::Sender<StreamObject<'static>>>>>,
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
    pub fn declare(&mut self, name: String, format: Dec) -> Result<DecHandle, StreamError> {
        let (object, dec_handle) = self.main_stream.make_declare(name, format)?;
        self.send_object(object)?;
        Ok(dec_handle)
    }

    /// Update a value for all connected clients.
    pub fn update(&mut self, dec_handle: DecHandle, value: Value) -> Result<(), StreamError> {
        let object = self.main_stream.make_update(dec_handle, value)?;
        self.send_object(object)?;
        Ok(())
    }

    /// Send a [`StreamObject`] to all connected clients.
    ///
    /// [`StreamObject`]: StreamObject
    fn send_object(&self, object: StreamObject<'static>) -> Result<(), StreamError> {
        match self.senders.lock() {
            Ok(mut senders) => {
                for sender in senders.iter_mut() {
                    if let Err(_) = sender.send(object.clone()) {
                        error!(
                            TAG,
                            "`StreamServer` failed to send object to a client thread!"
                        );
                    }
                }
            }

            Err(_) => {
                error!(TAG, "Could not lock senders list!");
                return Err(StreamError::IOError(io::Error::other("Mutex poisoned")));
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
        let mut client_count = 0;
        let senders = Arc::new(Mutex::new(Vec::new()));
        let thread_senders = senders.clone();

        thread::spawn(move || {
            let senders = thread_senders;

            for s in listener.incoming() {
                match s {
                    Ok(s) => {
                        let (tx, rx) = mpsc::channel();
                        info!(TAG, "Connecting to client {client_count} ...");

                        match senders.lock() {
                            Ok(mut v) => {
                                v.push(tx);
                            }

                            Err(e) => {
                                error!(
                                    TAG,
                                    "Could not lock senders list! Not connecting to client {client_count}! {e}"
                                );

                                continue;
                            }
                        }

                        thread::spawn(move || handle_stream_client(client_count, rx, s));
                        info!(TAG, "Connected to client {client_count}.");
                        client_count += 1;
                    }

                    Err(err) => {
                        critical!(
                            TAG,
                            "Could not accept incoming connected, stopping listener! {}",
                            err
                        );

                        break;
                    }
                }
            }
        });

        Ok(StreamServer {
            main_stream: Stream::new(()),
            senders: senders,
        })
    }
}

/// Handle an individual connection to a client, given a [`mpsc::Receiver`] for [`StreamObject`]s
/// which will be forwarded to the client.
///
/// [`StreamObject`]: StreamObject
/// [`mpsc::Receiver`]: mpsc::Receiver
fn handle_stream_client(client_id: i32, rx: mpsc::Receiver<raw::StreamObject>, stream: TcpStream) {
    let tag = format!("Client {client_id}");
    let this = thread::current_id().as_u64();

    let mut s = raw::Stream::new(stream);

    info!(&tag, "Client {client_id} handled on thread {:#X}", this);

    loop {
        match rx.try_recv() {
            Ok(object) => {
                if let Err(e) = s.send_object(object) {
                    critical!(&tag, "Failed to send object to client {}: {}", client_id, e);
                    break;
                }
            }

            Err(mpsc::TryRecvError::Empty) => {}

            Err(e) => {
                critical!(&tag, "Error receiving stream event: {e}");
                break;
            }
        }

        match s.next_event() {
            Ok(None) => {}

            Ok(Some(event)) => {
                warning!(
                    &tag,
                    "Client {} tried to send an event, it will be ignored: {:?}",
                    client_id,
                    event
                );
            }

            Err(e) => {
                critical!(
                    &tag,
                    "Malformed data on client {} stream: {}!",
                    client_id,
                    e
                );

                break;
            }
        }
    }

    critical!(
        &tag,
        "Closing connection for client {} and exiting thread {:#X}",
        client_id,
        this
    );
}
