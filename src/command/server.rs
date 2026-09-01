//! Server side command functionality, responsible for receiving and handling [`Command`]s, then
//! sending back [`CommandResponse`]s.
//!
//! [`Command`]: Command
//! [`CommandResponse`]: CommandResponse

use crate::{
    buffer_queue::BufferQueue,
    command::{
        Command, CommandParseError, CommandResponse, CommandResponseKind, StampedCommandData,
    },
    stream::serial::{Deserialize, SerialError, Serialize},
    time::MonoTime,
};
use std::{
    error::Error,
    fmt::Display,
    io::{self, Read, Write},
};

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
