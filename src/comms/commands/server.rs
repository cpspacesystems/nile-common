//! Server side command functionality, responsible for receiving and handling [`Command`]s, then
//! sending back [`CommandResponse`]s.
//!
//! [`Command`]: Command
//! [`CommandResponse`]: CommandResponse

use crate::{
    buffer_queue::BufferQueue,
    comms::{
        commands::{
            Command, CommandParseError, CommandResponse, CommandResponseKind, StampedCommandData,
        },
        serial::{Deserialize, SerialError, Serialize},
    },
    time::MonoTime,
};
use std::{
    error::Error,
    fmt::Display,
    io::{self, Read, Write},
    mem,
    net::{self, TcpListener, TcpStream, ToSocketAddrs},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::Duration,
};

const TAG: &'static str = "Command Server";

const TCP_TIMEOUT: Duration = Duration::from_millis(2);

/// A server for facilitating receiving and handling [`Command`].
///
/// [`Command`]: Command
pub struct CommandServer<T> {
    /// Backing device which should be [`Write`] and [`Read`].
    ///
    /// [`Write`]: Write
    /// [`Read`]: Read
    dev: T,

    /// Buffer of pending bytes from the `dev`.
    buf: BufferQueue<u8>,
}

impl<T> CommandServer<T> {
    /// Create a new [`CommandServer`] using the given device.
    ///
    /// [`CommandServer`]: CommandServer
    pub fn new(dev: T) -> Self {
        Self {
            dev,
            buf: BufferQueue::new(),
        }
    }
}

impl CommandServer<SingleClientTcpListener> {
    /// Bind an address to listen for a TCP connection on. This method will only accept a single
    /// client at a time.
    pub fn bind_and_listen<A>(addr: A) -> io::Result<Self>
    where
        A: ToSocketAddrs,
    {
        let dev = SingleClientTcpListener::bind_and_listen(addr)?;
        Ok(Self::new(dev))
    }

    /// Disconnect the current client if one is connected.
    pub fn disconnect_current_client(&self) -> io::Result<()> {
        self.dev.disconnect_current_client()
    }
}

impl<RW> CommandServer<RW>
where
    RW: Read + Write,
{
    /// Handle and respond to a [`Command`]. If no [`Command`] is pending then this function is a
    /// no-op. Be mindful that some errors can show in the [`CommandResponseKind`] and others in the
    /// [`Result`] wrapping it, the [`CommandResponseKind`] is what is sent back to the commanding
    /// machine, so if it is a problem with the [`CommandServer`] it should probably be in the
    /// [`Result`] rather than the [`CommandResponseKind`].
    ///
    /// [`Result`]: Result
    /// [`Command`]: Command
    /// [`CommandServer`]: CommandServer
    /// [`CommandResponseKind`]: CommandResponseKind
    pub fn handle_next_command<C, F>(&mut self, handler: F) -> Result<(), CommandServerError>
    where
        C: Command,
        F: Fn(C) -> Result<CommandResponseKind, CommandServerError>,
    {
        let received = match self.next_command_data()? {
            None => return Ok(()),
            Some(data) => data,
        };

        let command_received_at = MonoTime::now()?;
        let responded_to = received.command_data.command_id;

        let command = C::parse(received.command_data)?;
        let kind = handler(command)?;

        let response = CommandResponse {
            command_sent_at: received.timestamp,
            command_received_at,
            response_sent_at: MonoTime::now()?,
            responded_to,
            kind,
        };

        self.respond(response)?;

        Ok(())
    }
}

impl<R> CommandServer<R>
where
    R: Read,
{
    /// Deserialize the next [`CommandData`] off of the backing device of this [`CommandServer`].
    ///
    /// [`CommandData`]: CommandData
    /// [`CommandServer`]: CommandServer
    fn next_command_data(&mut self) -> Result<Option<StampedCommandData>, CommandServerError> {
        if self.buf.len() == 0 {
            self.recv()?;

            if self.buf.len() == 0 {
                return Ok(None);
            }
        }

        match StampedCommandData::deserialize(&mut self.buf) {
            Ok(command) => {
                self.buf.clip();
                Ok(Some(command))
            }

            Err(SerialError::UnexpectedEnd) => {
                self.buf.undo();
                Ok(None)
            }

            Err(e) => Err(CommandServerError::Serial(e)),
        }
    }

    /// Size of chunks received over the stream.
    const READ_LEN: usize = 128;

    /// Receive bytes over the backing device and append them to the [`CommandServer`]'s internal
    /// buffer.
    ///
    /// [`CommandServer`]: CommandServer
    pub fn recv(&mut self) -> io::Result<()> {
        let mut buf = vec![0u8; Self::READ_LEN];

        let len = match self.dev.read(&mut buf) {
            Ok(n) => n,

            Err(err) => {
                // These errors are largely mundane and indicate that we should retry

                return Err(err);
            }
        };

        buf.truncate(len);
        self.buf.stitch(buf);
        Ok(())
    }
}

impl<W> CommandServer<W>
where
    W: Write,
{
    /// Send a [`CommandResponse`].
    ///
    /// [`CommandResponse`]: CommandResponse
    fn respond(&mut self, response: CommandResponse) -> io::Result<()> {
        let buf = response.serialize();
        self.dev.write_all(&buf)
    }
}

/// A wrapper over [`TcpListener`] which threads and restricts connection to one client at a time.
///
/// [`TcpListener`]: TcpListener
pub struct SingleClientTcpListener {
    stream: Arc<Mutex<Option<TcpStream>>>,
    _thread_handle: JoinHandle<()>,
}

/// "run" a listener for [`SingleClientTcpListener`], this will not accept more than one client at a
/// time, and will place the current client's stream in the given `stream`.
///
/// [`SingleClientTcpListener`]: SingleClientTcpListener
fn run_listener(listener: TcpListener, stream: Arc<Mutex<Option<TcpStream>>>) {
    const TAG: &'static str = "Command Client Listener";

    loop {
        match listener.accept() {
            Ok(conn) => {
                info!(TAG, "New incoming connection from {}.", conn.1);

                if let Err(e) = conn.0.set_read_timeout(Some(TCP_TIMEOUT)) {
                    critical!(TAG, "Failed set read timeout for TCP stream: {}", e);
                    critical!(TAG, "Exiting thread!");
                    return;
                }

                if let Err(e) = conn.0.set_write_timeout(Some(TCP_TIMEOUT)) {
                    critical!(TAG, "Failed set read timeout for TCP stream: {}", e);
                    critical!(TAG, "Exiting thread!");
                    return;
                }

                let mut s = match stream.lock() {
                    Ok(s) => s,
                    Err(e) => {
                        critical!(TAG, "Failed to lock stream to accept connection: {}", e);
                        critical!(TAG, "Exiting thread!");
                        return;
                    }
                };

                if s.is_none() {
                    info!(TAG, "Accepting connection from {}.", conn.1);
                    *s = Some(conn.0);
                } else {
                    info!(TAG, "Rejecting connection as one is already active.");
                    let _ = conn.0.shutdown(net::Shutdown::Both);
                }
            }

            Err(e) => {
                critical!(TAG, "Failed to accept connection: {}", e);
                critical!(TAG, "Exiting thread!");
                return;
            }
        }
    }
}

impl SingleClientTcpListener {
    /// Bind a [`TcpListener`] and spawn a thread to listen for clients, only one of which will be
    /// active at a time.
    ///
    /// [`TcpListener`]: TcpListener
    fn bind_and_listen<A>(addr: A) -> io::Result<Self>
    where
        A: ToSocketAddrs,
    {
        let listener = TcpListener::bind(addr)?;
        let stream = Arc::new(Mutex::new(None));
        let thread_stream = stream.clone();

        info!(TAG, "Server listening on {}", listener.local_addr()?);

        let handle = thread::spawn(move || run_listener(listener, thread_stream));

        Ok(Self {
            stream,
            _thread_handle: handle,
        })
    }

    /// Disconnect the current client if one is connected.
    fn disconnect_current_client(&self) -> io::Result<()> {
        match self.stream.lock() {
            Ok(mut client) => {
                if let Some(c) = client.as_ref() {
                    // this is likely to fail, but if it doesn't we want to call it
                    let _ = c.shutdown(net::Shutdown::Both);
                }

                *client = None;
                Ok(())
            }

            Err(e) => Err(io::Error::new(io::ErrorKind::NotConnected, e.to_string())),
        }
    }
}

impl Read for SingleClientTcpListener {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let guard = match self.stream.lock() {
            Ok(guard) => guard,

            Err(e) => {
                return Err(io::Error::new(io::ErrorKind::NotConnected, e.to_string()));
            }
        };

        match guard.as_ref().map(|mut g| g.read(buf)) {
            Some(Ok(0)) => {
                info!(TAG, "Client disconnected.");
                mem::drop(guard);
                self.disconnect_current_client()?;
                Ok(0)
            }

            Some(Err(e))
                if e.kind() == io::ErrorKind::ConnectionReset
                    || e.kind() == io::ErrorKind::ConnectionAborted =>
            {
                info!(TAG, "Client disconnected.");
                mem::drop(guard);
                self.disconnect_current_client()?;
                Ok(0)
            }

            Some(Ok(n)) => Ok(n),

            Some(Err(e))
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::ResourceBusy =>
            {
                Ok(0)
            }

            Some(Err(e)) => Err(io::Error::new(io::ErrorKind::NotConnected, e.to_string())),

            None => Ok(0),
        }
    }
}

impl Write for SingleClientTcpListener {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.stream.lock() {
            Ok(mut maybe_conn) => match maybe_conn.as_mut() {
                Some(conn) => conn.write(buf),
                None => Ok(0),
            },

            Err(e) => Err(io::Error::new(io::ErrorKind::NotConnected, e.to_string())),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self.stream.lock() {
            Ok(mut maybe_conn) => match maybe_conn.as_mut() {
                Some(conn) => conn.flush(),
                None => Ok(()),
            },

            Err(e) => Err(io::Error::new(io::ErrorKind::NotConnected, e.to_string())),
        }
    }
}

/// Errors which may be produced by the [`CommandServer`]. Really just the union of multipl error
/// types.
///
/// [`CommandServer`]: CommandServer
#[derive(Debug)]
pub enum CommandServerError {
    Serial(SerialError),
    Io(io::Error),
    CommandParseError(CommandParseError),
}

impl Display for CommandServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Serial(err) => write!(f, "Serial error: {err}"),
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::CommandParseError(err) => write!(f, "`CommandParseError`: {err}"),
        }
    }
}

impl Error for CommandServerError {}

impl From<io::Error> for CommandServerError {
    fn from(value: io::Error) -> Self {
        CommandServerError::Io(value)
    }
}

impl From<SerialError> for CommandServerError {
    fn from(value: SerialError) -> Self {
        CommandServerError::Serial(value)
    }
}

impl From<CommandParseError> for CommandServerError {
    fn from(value: CommandParseError) -> Self {
        CommandServerError::CommandParseError(value)
    }
}
