//! For sending commands between devices, one way for commands and the other way for responses. If
//! you're looking to control the NILE Stand see [`CommandClient`].
//!
//! [`CommandClient`]: crate::comms::commands::client::CommandClient

use crate::{
    buffer_queue::BufferQueue,
    comms::serial::{Deserialize, SerialError, Serialize},
    time,
};
use std::{error::Error, fmt::Display, io};

pub mod client;
pub mod controls;
pub mod server;

/// Intermediate representation for commands being sent between NILE devices. [`CommandData`] has
/// instances of the [`Serialize`] and [`Deserialize`] traits implemented on it.
///
/// [`Serialize`]: Serialize
/// [`Deserialize`]: Deserialize
/// [`CommandData`]: CommandData
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandData {
    /// ID of the command, this will likely be some enum value or other identifier, without actual
    /// data of any kind.
    pub command_id: CommandId,

    /// Blob of binary data which may be interpreted as arguments for the command.
    pub arg_data: Vec<u8>,
}

/// The composition of [`CommandData`] and [`time::MonoTime`].
///
/// [`CommandData`]: CommandData
/// [`time::MonoTime`]: time::MonoTime
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StampedCommandData {
    pub(crate) command_data: CommandData,
    pub(crate) timestamp: time::MonoTime,
}

/// Append a timestamp to a [`CommandData`].
///
/// [`CommandData`]: CommandData
pub(crate) fn stamped_command_data(command_data: CommandData) -> io::Result<StampedCommandData> {
    Ok(StampedCommandData {
        command_data,
        timestamp: time::MonoTime::now()?,
    })
}

/// ID of a [`Command`].
///
/// [`Command`]: Command
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CommandId(pub u32);

/// Trait for any type representing a command. Also see [`CommandData`], which is the primary
/// representation of [`Command`]s at a low level and what is actually serialized and sent.
///
/// [`Command`]: Command
/// [`CommandData`]: CommandData
pub trait Command: Sized {
    /// Destructure this [`Command`] into an intermediate [`CommandData`] which may be serialized.
    ///
    /// [`Command`]: Command
    /// [`CommandData`]: CommandData
    fn data(&self) -> CommandData;

    /// "parse" a loosely structured [`CommandData`] into the [`Command`],
    ///
    /// [`Command`]: Command
    /// [`CommandData`]: CommandData
    fn parse(data: CommandData) -> Result<Self, CommandParseError>;
}

/// A response to a [`Command`], after it has been sent to another device and ran.
///
/// [`Command`]: Command
#[derive(Debug, Clone)]
pub struct CommandResponse {
    /// The time the [`Command`] was sent, sampled on the sending machine.
    ///
    /// [`Command`]: Command
    pub command_sent_at: time::MonoTime,

    /// The time the server got the [`Command`], sampled on the receiving machine.
    ///
    /// [`Command`]: Command
    pub command_received_at: time::MonoTime,

    /// The time the server sent this [`CommandResponse`], sampled on the receiving machine.
    ///
    /// [`CommandResponse`]: CommandResponse
    pub response_sent_at: time::MonoTime,

    /// [`CommandId`] of the [`Command`]/[`CommandData`] that this [`CommandResponse`] is for.
    ///
    /// [`Command`]: Command
    /// [`CommandId`]: CommandId
    /// [`CommandData`]: CommandData
    /// [`CommandResponse`]: CommandResponse
    pub responded_to: CommandId,

    /// "Kind" of this response, indicates success/failure and type thereof.
    pub kind: CommandResponseKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandResponseKind {
    Success,

    ParseError(CommandParseError),

    /// I/O errors are sort of opaque so I'm making them [`String`]s here from their instance of
    /// [`ToString`].
    ///
    /// [`String`]: String
    /// [`ToString`]: ToString
    IoError(String),

    /// Catch-all for remaining errors.
    Other(String),
}

impl<T> From<Result<T, CommandParseError>> for CommandResponseKind {
    fn from(value: Result<T, CommandParseError>) -> Self {
        match value {
            Ok(_) => CommandResponseKind::Success,
            Err(err) => CommandResponseKind::ParseError(err),
        }
    }
}

impl<T> From<Result<T, io::Error>> for CommandResponseKind {
    fn from(value: Result<T, io::Error>) -> Self {
        match value {
            Ok(_) => CommandResponseKind::Success,
            Err(err) => CommandResponseKind::IoError(err.to_string()),
        }
    }
}

/// Errors to do with parsing commands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandParseError {
    /// The [`CommandId`] of the [`Command`] was invalid.
    ///
    /// [`Command`]: Command
    /// [`CommandId`]: CommandId
    UnrecognizedId(CommandId),

    /// The command data of the [`Command`] was malformed in some way.
    ///
    /// [`Command`]: Command
    MalformedCommandData(String),
}

impl Display for CommandParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CommandParseError::UnrecognizedId(command_id) => write!(
                f,
                "{} is not a valid ID for this instance of `Command`",
                command_id.0
            ),
            CommandParseError::MalformedCommandData(s) => {
                write!(f, "Binary blob for command data was malformed: {}", s)
            }
        }
    }
}

impl Error for CommandParseError {}

impl Serialize for CommandData {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.command_id.0.to_be_bytes().to_vec();
        buf.append(&mut self.arg_data.serialize());
        buf
    }
}

impl Deserialize for CommandData {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        let command_id = CommandId(u32::deserialize(buf)?);
        let arg_data = Vec::deserialize(buf)?;

        Ok(CommandData {
            command_id,
            arg_data,
        })
    }
}

impl Serialize for StampedCommandData {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.command_data.serialize();
        buf.append(&mut self.timestamp.serialize());
        buf
    }
}

impl Deserialize for StampedCommandData {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        Ok(Self {
            command_data: CommandData::deserialize(buf)?,
            timestamp: time::MonoTime::deserialize(buf)?,
        })
    }
}

impl Serialize for CommandId {
    fn serialize(&self) -> Vec<u8> {
        self.0.serialize()
    }
}

impl Deserialize for CommandId {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        Ok(CommandId(u32::deserialize(buf)?))
    }
}

impl Serialize for CommandResponse {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.append(&mut self.command_sent_at.serialize());

        buf.append(&mut self.command_received_at.serialize());
        buf.append(&mut self.response_sent_at.serialize());

        buf.append(&mut self.responded_to.serialize());
        buf.append(&mut self.kind.serialize());

        buf
    }
}

impl Deserialize for CommandResponse {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        Ok(Self {
            command_sent_at: time::MonoTime::deserialize(buf)?,

            command_received_at: time::MonoTime::deserialize(buf)?,
            response_sent_at: time::MonoTime::deserialize(buf)?,

            responded_to: CommandId::deserialize(buf)?,
            kind: CommandResponseKind::deserialize(buf)?,
        })
    }
}

impl Serialize for CommandResponseKind {
    fn serialize(&self) -> Vec<u8> {
        match self {
            CommandResponseKind::Success => vec![b'S'],

            CommandResponseKind::ParseError(command_parse_error) => {
                let mut buf = vec![b'P'];
                buf.append(&mut command_parse_error.serialize());
                buf
            }

            CommandResponseKind::IoError(s) => {
                let mut buf = vec![b'I'];
                buf.append(&mut s.serialize());
                buf
            }

            CommandResponseKind::Other(s) => {
                let mut buf = vec![b'O'];
                buf.append(&mut s.serialize());
                buf
            }
        }
    }
}

impl Deserialize for CommandResponseKind {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        let tag = match buf.look(1) {
            None => return Err(SerialError::UnexpectedEnd),
            Some(b) => b[0],
        };

        match tag {
            b'S' => Ok(CommandResponseKind::Success),

            b'P' => {
                let parse_err = CommandParseError::deserialize(buf)?;
                Ok(CommandResponseKind::ParseError(parse_err))
            }

            b'I' => {
                let io_err = String::deserialize(buf)?;
                Ok(CommandResponseKind::IoError(io_err))
            }

            b'O' => {
                let other_err = String::deserialize(buf)?;
                Ok(CommandResponseKind::Other(other_err))
            }

            _ => Err(SerialError::Malformed),
        }
    }
}

impl Serialize for CommandParseError {
    fn serialize(&self) -> Vec<u8> {
        match self {
            CommandParseError::UnrecognizedId(command_id) => {
                let mut buf = vec![b'u'];
                buf.append(&mut command_id.0.to_be_bytes().to_vec());
                buf
            }

            CommandParseError::MalformedCommandData(s) => {
                let mut buf = vec![b'm'];
                buf.append(&mut s.serialize());
                buf
            }
        }
    }
}

impl Deserialize for CommandParseError {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        match buf.look(1) {
            None => Err(SerialError::UnexpectedEnd),
            Some(tag) => match tag[0] {
                b'm' => {
                    let s = String::deserialize(buf)?;
                    Ok(CommandParseError::MalformedCommandData(s))
                }

                b'u' => {
                    let be_bytes = match buf.look(size_of::<u32>()) {
                        Some(bytes) => bytes,
                        None => return Err(SerialError::UnexpectedEnd),
                    };

                    let id =
                        u32::from_be_bytes(*be_bytes.as_array().expect("Should be size of `u32`"));
                    Ok(CommandParseError::UnrecognizedId(CommandId(id)))
                }

                _ => Err(SerialError::Malformed),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        buffer_queue::BufferQueue,
        comms::commands::{CommandData, StampedCommandData, stamped_command_data},
        comms::serial::{Deserialize, Serialize},
    };

    #[test]
    fn data_roundtrip() {
        let data = [
            CommandData {
                command_id: super::CommandId(12),
                arg_data: vec![12, 23, 128],
            },
            CommandData {
                command_id: super::CommandId(97123),
                arg_data: vec![12, 23, 123, 63, 245],
            },
            CommandData {
                command_id: super::CommandId(97123),
                arg_data: vec![],
            },
        ];

        for v in data {
            let mut buf = BufferQueue::new();
            buf.stitch(v.serialize());
            assert_eq!(v, CommandData::deserialize(&mut buf).unwrap())
        }
    }

    #[test]
    fn stamped_data_roundtrip() {
        let data = [
            stamped_command_data(CommandData {
                command_id: super::CommandId(12),
                arg_data: vec![12, 23, 128],
            })
            .unwrap(),
            stamped_command_data(CommandData {
                command_id: super::CommandId(97123),
                arg_data: vec![12, 23, 123, 63, 245],
            })
            .unwrap(),
            stamped_command_data(CommandData {
                command_id: super::CommandId(97123),
                arg_data: vec![],
            })
            .unwrap(),
        ];

        for v in data {
            let mut buf = BufferQueue::new();
            buf.stitch(v.serialize());
            assert_eq!(v, StampedCommandData::deserialize(&mut buf).unwrap())
        }
    }
}
