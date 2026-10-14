//! Client side command functionality, responsible for sending [`Command`]s and retreiving
//! [`CommandResponse`]s from the server (usually NILE Stand).
//!
//! [`Command`]: Command
//! [`CommandResponse`]: CommandResponse

use crate::{
    buffer_queue::BufferQueue,
    comms::{
        commands::{Command, CommandResponse, stamped_command_data},
        serial::{Deserialize, SerialError, Serialize},
    },
};
use std::{
    error::Error,
    fmt::Display,
    io::{self, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    sync::mpsc,
    thread::{self, JoinHandle},
    time::Duration,
};

const TAG: &'static str = "Command Client";
const TCP_CONNECT_TIMEOUT: Duration = Duration::from_millis(100);
const TCP_TIMEOUT: Duration = Duration::from_millis(2);

/// Client for sending [`Command`]s using a generic backing device. For the most normal use case use
/// [`CommandClient::connect`] to connect over TCP.
///
/// [`Command`]: Command
/// [`CommandClient::connect`]: CommandClient::connect
pub struct CommandClient<T> {
    dev: T,
    buf: BufferQueue<u8>,
}

impl<T> CommandClient<T> {
    /// Create a new [`CommandClient`] with an empty internal buffer and the given backing device.
    /// The backing device should probably implement _both_ [`Read`] and [`Write`].
    ///
    /// [`CommandClient`]: CommandClient
    /// [`Read`]: Read
    /// [`Write`]: Write
    pub fn new(dev: T) -> CommandClient<T> {
        Self {
            dev,
            buf: BufferQueue::new(),
        }
    }
}

impl CommandClient<TcpStream> {
    /// Connect to a [`CommandServer`] at the given address.
    ///
    /// [`CommandServer`]: crate::comms::commands::server::CommandServer
    pub fn connect<A>(addr: A) -> io::Result<Self>
    where
        A: ToSocketAddrs,
    {
        let dev = match addr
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

        dev.set_read_timeout(Some(TCP_TIMEOUT))?;
        dev.set_write_timeout(Some(TCP_TIMEOUT))?;

        info!(TAG, "Connected to {}.", dev.peer_addr()?);

        Ok(Self::new(dev))
    }
}

impl<RW> CommandClient<RW>
where
    RW: Read + Write,
{
    /// Fork out a thread which handles calls to [`CommandClient::send_command`] on the current
    /// thread's bahalf, sending [`Command`]s sent to it and sending [`CommandResponse`]s back via
    /// the returned [`CommandClientHandle`].
    ///
    /// [`Command`]: Command
    /// [`CommandResponse`]: CommandResponse
    /// [`CommandClientHandle`]: CommandClientHandle
    /// [`CommandClient::send_command`]
    pub fn fork_thread<C>(mut self) -> CommandClientHandle<C>
    where
        RW: Send + 'static,
        C: Command + Send + 'static,
    {
        let (command_tx, command_rx) = mpsc::channel();
        let (response_tx, response_rx) = mpsc::channel();

        let _join_handle = thread::spawn(move || {
            const TAG: &'static str = "Command Client Thread";

            while let Ok(command) = command_rx.recv() {
                if let Err(e) = response_tx.send(self.send_command(command)) {
                    critical!(TAG, "Failed to send response: {}", e);
                    critical!(TAG, "Exiting thread ...");
                    break;
                }
            }
        });

        CommandClientHandle {
            _join_handle,
            command_tx,
            response_rx,
        }
    }

    /// Send a [`Command`] and wait for a [`CommandResponse`]. It is the caller's responsibility (in
    /// conjunction with the consumer on the other machine) to ensure parity between the sender and
    /// receiver's [`Command`] type.
    ///
    /// [`Command`]: Command
    /// [`CommandResponse`]: CommandResponse
    pub fn send_command<C>(&mut self, command: C) -> Result<CommandResponse, CommandClientError>
    where
        C: Command,
    {
        let command = stamped_command_data(command.data())?;
        self.dev.write_all(&command.serialize())?;

        loop {
            self.recv()?;

            if let Some(res) = self.read_response()? {
                return Ok(res);
            }
        }
    }
}

impl<R> CommandClient<R>
where
    R: Read,
{
    const READ_LEN: usize = 128;

    /// Read out a [`CommandResponse`], if enough data has been received to do so.
    ///
    /// [`CommandResponse`]: CommandResponse
    fn read_response(&mut self) -> Result<Option<CommandResponse>, SerialError> {
        let res = match CommandResponse::deserialize(&mut self.buf) {
            Err(SerialError::UnexpectedEnd) => return Ok(None),
            Err(e) => return Err(e),
            Ok(r) => r,
        };

        self.buf.clip();
        Ok(Some(res))
    }

    /// Receive new data over the [`CommandClient`]'s backing device.
    ///
    /// [`CommandClient`]: CommandClient
    fn recv(&mut self) -> io::Result<()> {
        let mut buf = vec![0u8; Self::READ_LEN];

        let len = match self.dev.read(&mut buf) {
            Ok(n) => n,

            Err(err) => {
                // These errors are largely mundane and indicate that we should retry

                if err.kind() == io::ErrorKind::WouldBlock {
                    return Ok(());
                }

                if err.kind() == io::ErrorKind::ResourceBusy {
                    return Ok(());
                }

                return Err(err);
            }
        };

        buf.truncate(len);
        self.buf.stitch(buf);
        Ok(())
    }
}

/// A handle on a forked out thread handling the [`CommandClient`].
///
/// [`CommandClient`]: CommandClient
pub struct CommandClientHandle<C> {
    _join_handle: JoinHandle<()>,
    command_tx: mpsc::Sender<C>,
    response_rx: mpsc::Receiver<Result<CommandResponse, CommandClientError>>,
}

impl<C> CommandClientHandle<C>
where
    C: Command,
{
    /// Send a [`Command`] to the [`CommandClient`].
    ///
    /// [`Command`]: Command
    /// [`CommandClient`]: CommandClient
    pub fn send_command(&self, command: C) -> Result<(), mpsc::SendError<C>> {
        self.command_tx.send(command)
    }

    /// Block this thread and wait for a [`CommandResponse`] from the [`CommandClient`].
    ///
    /// [`CommandClient`]: CommandClient
    /// [`CommandResponse`]: CommandResponse
    pub fn get_response(
        &self,
    ) -> Result<Result<CommandResponse, CommandClientError>, mpsc::RecvError> {
        self.response_rx.recv()
    }

    /// Check for a [`CommandResponse`] from the [`CommandClient`] and don't block this thread to
    /// wait for one.
    ///
    /// [`CommandClient`]: CommandClient
    /// [`CommandResponse`]: CommandResponse
    pub fn try_get_response(
        &self,
    ) -> Result<Result<CommandResponse, CommandClientError>, mpsc::TryRecvError> {
        self.response_rx.try_recv()
    }
}

/// Errors that may be produced by a [`CommandClient`].
///
/// [`CommandClient`]: CommandClient
#[derive(Debug)]
pub enum CommandClientError {
    Io(io::Error),
    Serial(SerialError),
}

impl Display for CommandClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::Serial(err) => write!(f, "Serial error: {err}"),
        }
    }
}

impl Error for CommandClientError {}

impl From<io::Error> for CommandClientError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<SerialError> for CommandClientError {
    fn from(value: SerialError) -> Self {
        Self::Serial(value)
    }
}
