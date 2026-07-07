//! Streaming between two devices or processes over some full duplex medium of sequential bytes (a
//! file, socket, pipe, etc). Made specifically for updating a set of values, which may be declared
//! dynamically, but commands and events could easily be made to work using enumerations.
//!
//! Summary of the format:
//!
//! Stream Object Tag:
//!  - Declaration
//!     - [`DecTag`]
//!     - Name
//!     - Optional extra data based on format
//!  - Value Update
//!     - TimeStamp ([`MonoTime`])
//!     - [`DecHandle`]
//!     - [`Value`](format in the [`Dec`] associated with the [`DecHandle`])
//!  - Log Message
//!     - TODO

use crate::{
    buffer_queue::BufferQueue,
    log,
    remap::{Remap, RemapError},
    time::MonoTime,
};
use std::{
    collections::HashMap,
    error::Error,
    fmt::Display,
    io::{self, Read, Write},
    sync::{Arc, RwLock},
};

/// A stream of values and their formats over a byte-readable device or similar. The [`log::Target`]
/// implementation for this type is not directly on it and instead on a [`SyncStream`] type alias.
///
/// [`log::Target`]: log::Target
/// [`SyncStream`]: SyncStream
#[derive(Debug)]
pub struct Stream<T> {
    dec_map: DecMap,
    buffer: BufferQueue<u8>,
    stream: T,
}

/// [`Stream`] wrapped in sync structures.
///
/// [`Stream`]: Stream
pub type SyncStream<T> = Arc<RwLock<Stream<T>>>;

/// Data capture and deserialized over a [`Stream`] after being processed by the [`Stream`] iteself.
///
/// [`Stream`]: Stream
#[derive(Debug, Clone)]
pub enum StreamEvent<'m> {
    ValueDeclared(String, DecHandle),
    ValueUpdated(ValueUpdate),
    MessageLogged(log::Message<'m>),
}

impl<T> Stream<T> {
    /// Create a new [`Stream`] with the given source of bytes.
    ///
    /// [`Stream`]: Stream
    pub fn new(stream: T) -> Self {
        Self {
            dec_map: DecMap::new(),
            buffer: BufferQueue::new(),
            stream,
        }
    }

    /// Lookup the format [`Dec`] of a given [`DecHandle`].
    ///
    /// [`Dec`]: Dec
    /// [`DecHandle`]: DecHandle
    pub fn lookup(&self, dec_handle: DecHandle) -> Option<&Dec> {
        self.dec_map.get(dec_handle)
    }
}

impl<R> Stream<R>
where
    R: Read,
{
    /// Deserialize the next event off the [`Stream`]. This function will receive new bytes and
    /// deserialize [`StreamEvent`]s from them.
    ///
    /// Error are never mundane, if ever there are not enough bytes to deserialize an event this
    /// function will return [`None`], all [`Err`] variants should be treated as critical/fatal
    /// errors.
    ///
    /// [`Stream`]: Stream
    /// [`StreamEvent`]: StreamEvent
    /// [`None`]: Option::None
    /// [`Err`]: Result::Err
    pub fn next_event(&mut self) -> Result<Option<StreamEvent<'_>>, DeserializeError> {
        self.recv().map_err(|e| DeserializeError::IOError(e))?;

        match deserialize_stream_object(&self.dec_map, &mut self.buffer) {
            // Handle the singular "mundane" error and turn it into a non-error return value,
            // rolling back the buffer so that the next event will be parsed from the same position
            Err(DeserializeError::UnexpectedEnd) => {
                self.buffer.undo();
                Ok(None)
            }

            Err(err) => Err(err),

            Ok(object) => {
                self.buffer.clip();

                match object {
                    StreamObject::Declaration(declaration) => Ok(Some(StreamEvent::ValueDeclared(
                        declaration.name.clone(),
                        self.dec_map.add(declaration)?,
                    ))),

                    StreamObject::ValueUpdate(value_update) => {
                        Ok(Some(StreamEvent::ValueUpdated(value_update)))
                    }

                    StreamObject::LogMessage(message) => {
                        Ok(Some(StreamEvent::MessageLogged(message)))
                    }
                }
            }
        }
    }

    /// Size of chunks received over the stream.
    const STREAM_READ_LEN: usize = 2048;

    /// Receive bytes over the stream and append them to the buffer.
    fn recv(&mut self) -> io::Result<()> {
        let mut buf = vec![0u8; Self::STREAM_READ_LEN];
        self.stream.read(&mut buf)?;
        self.buffer.stitch(buf);
        Ok(())
    }
}

impl<W> Stream<W>
where
    W: Write,
{
    /// Declare a [`Value`] you intend to update later with the given [`Dec`] format and a name.
    /// The name doesn't need to be unique (though it probably should be anyways) but you cannot
    /// redeclare the same name with a different [`Dec`], this would instead declare a new value
    /// with the new format and give a different [`DecHandle`].
    ///
    /// The [`DecHandle`] returned by this function is the way the [`Dec`], name, and future
    /// [`Value`]s will be identified, its value will match that of the receiving end of this
    /// [`Stream`] and may be compared for debugging purposes.
    ///
    /// [`Dec`]: Dec
    /// [`DecHandle`]: DecHandle
    /// [`Value`]: Value
    /// [`Stream`]: Stream
    pub fn declare(&mut self, name: String, format: Dec) -> Result<DecHandle, DeserializeError> {
        let declaration = Declaration { name, dec: format };
        let dec_handle = self.dec_map.add(declaration.clone())?;
        let object = StreamObject::Declaration(declaration);

        self.stream.write_all(&object.serialize())?;
        self.stream.flush()?;

        Ok(dec_handle)
    }

    /// Update a [`Value`]. The resulting update will be stamped with the present time. This
    /// function will _not_ check that the given [`Value`] matches its declared format, that is the
    /// caller's responsibility. Use the [`DecHandle`] returned by [`Stream::declare`] to update
    /// that declaration's [`Value`].
    ///
    /// [`DecHandle`]: DecHandle
    /// [`Value`]: Value
    /// [`Stream::update`]: Stream::update
    pub fn update(&mut self, dec_handle: DecHandle, value: Value) -> Result<(), DeserializeError> {
        let value_update = StreamObject::ValueUpdate(ValueUpdate {
            timestamp: MonoTime::now()?,
            dec_handle,
            value,
        });

        let buf = value_update.serialize();
        self.stream.write_all(&buf)?;
        self.stream.flush()?;

        Ok(())
    }
}

impl<W> log::Target for SyncStream<W>
where
    W: Write + Sync + Send,
{
    fn log(&self, msg: &log::Message) -> io::Result<()> {
        let stream_object = StreamObject::LogMessage(msg.to_owned());
        let buf = stream_object.serialize();
        let mut wr_lock = self.write().map_err(|e| io::Error::other(e.to_string()))?;
        wr_lock.stream.write_all(&buf)?;
        wr_lock.stream.flush()?;
        Ok(())
    }
}

/// A mapping for [`Declaration`]s, split into parts (name and [`Dec`]) and labeled with
/// [`DecHandle`]s for access.
///
/// [`Declaration`]: Declaration
/// [`Dec`]: Dec
/// [`DecHandle`]: DecHandle
#[derive(Debug, Clone)]
struct DecMap(Remap<Dec>);

impl DecMap {
    /// Create a new [`DecMap`].
    ///
    /// [`DecMap`]: DecMap
    fn new() -> DecMap {
        DecMap(Remap::new())
    }

    /// Add a new [`Declaration`] to the [`DecMap`]. It will be accessible by the returned
    /// [`DecHandle`] via [`get`].
    ///
    /// [`Declaration`]: Declaration
    /// [`DecMap`]: DecMap
    /// [`DecHandle`]: DecHandle
    /// [`get`]: DecMap::get
    fn add(&mut self, dec: Declaration) -> Result<DecHandle, RemapError> {
        let remap_key = self.0.insert(&dec.name, dec.dec)?;
        Ok(DecHandle(remap_key))
    }

    /// Get a [`Dec`] data format via the [`DecHandle`] returned when adding a new [`Declaration`].
    ///
    /// [`Dec`]: Dec
    /// [`DecHandl`]: DecHandle
    /// [`Declaration`]: Declaration
    fn get(&self, DecHandle(remap_key): DecHandle) -> Option<&Dec> {
        self.0.get(&remap_key)
    }
}

/// The highest level object over a stream, all things sent over a stream can be represented as a
/// variant of this type.
#[derive(Debug, Clone)]
enum StreamObject<'m> {
    Declaration(Declaration),
    ValueUpdate(ValueUpdate),
    LogMessage(log::Message<'m>),
}

/// Tag for determining variant of a [`StreamObject`].
///
/// [`StreamObject`]: StreamObject
#[repr(u8)]
enum StreamObjectTag {
    Declaration = b'D',
    ValueUpdate = b'V',
    LogMessage = b'L',
}

impl TryFrom<u8> for StreamObjectTag {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        use StreamObjectTag::*;

        Ok(match value {
            value if value == Declaration as _ => Declaration,
            value if value == ValueUpdate as _ => ValueUpdate,
            value if value == LogMessage as _ => LogMessage,
            _ => return Err(()),
        })
    }
}

/// A declaration of the name and format of [`Value`]s to come.
///
/// [`Value`]: Value
#[derive(Debug, Clone)]
pub struct Declaration {
    name: String,
    dec: Dec,
}

/// A [`Value`] format representation, used in [`Declaration`]s.
///
/// [`Value`]: Value
/// [`Declaration`]: Declaration
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dec {
    F32,
    F64,

    I16,
    I32,
    I64,

    U16,
    U32,
    U64,

    Enumeration(HashMap<i32, String>),
}

/// Tags for [`Dec`]s to determine the variant in serialized format.
///
/// [`Dec`]: Dec
#[repr(u8)]
enum DecTag {
    F32 = b'f',
    F64 = b'd',

    I16 = b'S',
    I32 = b'i',
    I64 = b'L',

    U16 = b's',
    U32 = b'u',
    U64 = b'l',

    Enumeration = b'e',
}

impl TryFrom<u8> for DecTag {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        use DecTag::*;

        Ok(match value {
            value if value == F32 as _ => F32,
            value if value == F64 as _ => F64,

            value if value == I16 as _ => I16,
            value if value == I32 as _ => I32,
            value if value == I64 as _ => I64,

            value if value == U16 as _ => U16,
            value if value == U32 as _ => U32,
            value if value == U64 as _ => U64,

            value if value == Enumeration as _ => Enumeration,

            _ => return Err(()),
        })
    }
}

/// An update to a [`Value`] which we store. This update is tagged with a handle to the declaration
/// of the format of that [`Value`] (which is a [`Dec`]), as well as a timestamp.
///
/// [`Value`]: Value
/// [`Dec`]: Dec
#[derive(Debug, Clone, Copy)]
pub struct ValueUpdate {
    timestamp: MonoTime,
    dec_handle: DecHandle,
    value: Value,
}

/// Handle for [`Dec`]s within [`DecMap`]s.
///
/// [`Dec`]: Dec
/// [`DecMap`]: DecMap
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct DecHandle(u32);

/// Pre-serialize values over a stream, this type can be serialized freely and is the base
/// representation of values (not declarations thereof).
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Value {
    F32(f32),
    F64(f64),

    I16(i16),
    I32(i32),
    I64(i64),

    U16(u16),
    U32(u32),
    U64(u64),

    Enumeration(i32),
}

/// Deserialize a [`StreamObject`], this function determines what kind of [`StreamObject`] it is,
/// unlike the functions which can be used to deserialize its individual variants.
///
/// [`StreamObject`]: StreamObject
fn deserialize_stream_object(
    decs: &DecMap,
    buf: &mut BufferQueue<u8>,
) -> Result<StreamObject<'static>, DeserializeError> {
    let clipping = buf.look(1).ok_or(DeserializeError::UnexpectedEnd)?;
    let first = clipping.first().ok_or(DeserializeError::UnexpectedEnd)?;

    match StreamObjectTag::try_from(*first) {
        Ok(StreamObjectTag::Declaration) => {
            Declaration::deserialize(buf).map(|d| StreamObject::Declaration(d))
        }

        Ok(StreamObjectTag::ValueUpdate) => {
            deserialize_value_update(decs, buf).map(|vu| StreamObject::ValueUpdate(vu))
        }

        Ok(StreamObjectTag::LogMessage) => {
            let message = log::Message::deserialize(buf)?;
            Ok(StreamObject::LogMessage(message))
        }

        Err(_) => Err(DeserializeError::Malformed),
    }
}

/// Deserialize a value update from the [`BufferQueue`], using the parsed out [`DecHandle`] to
/// lookup a vlue format [`Dec`] within the [`DecMap`].
///
/// [`BufferQueue`]: BufferQueue
/// [`Dec`]: Dec
/// [`DecMap`]: DecMap
/// [`DecHandle`]: DecHandle
fn deserialize_value_update(
    decs: &DecMap,
    buf: &mut BufferQueue<u8>,
) -> Result<ValueUpdate, DeserializeError> {
    let timestamp = MonoTime::deserialize(buf)?;
    let dec_handle = DecHandle::deserialize(buf)?;

    let dec = decs
        .get(dec_handle)
        .ok_or(DeserializeError::UndeclaredFormat(dec_handle))?;

    Ok(ValueUpdate {
        timestamp,
        dec_handle,
        value: deserialize_value(dec, buf)?,
    })
}

/// Deserialize a [`Value`] from bytes off the front of the given [`BufferQueue`].
///
/// [`Value`]: Value
/// [`BufferQueue`]: BufferQueue
fn deserialize_value<'b>(dec: &Dec, buf: &mut BufferQueue<u8>) -> Result<Value, DeserializeError> {
    match dec {
        Dec::F32 => Ok(Value::F32(f32::deserialize(buf)?)),
        Dec::F64 => Ok(Value::F64(f64::deserialize(buf)?)),

        Dec::I16 => Ok(Value::I16(i16::deserialize(buf)?)),
        Dec::I32 => Ok(Value::I32(i32::deserialize(buf)?)),
        Dec::I64 => Ok(Value::I64(i64::deserialize(buf)?)),

        Dec::U16 => Ok(Value::U16(u16::deserialize(buf)?)),
        Dec::U32 => Ok(Value::U32(u32::deserialize(buf)?)),
        Dec::U64 => Ok(Value::U64(u64::deserialize(buf)?)),

        Dec::Enumeration(hash_map) => {
            let i = i32::deserialize(buf)?;

            if hash_map.contains_key(&i) {
                Ok(Value::Enumeration(i))
            } else {
                Err(DeserializeError::UndeclaredVariant(i))
            }
        }
    }
}

/// Inverse of [`Serialize`], parse through bytes to produce a value.
///
/// [`Serialize`]: Serialize
pub trait Deserialize: Sized {
    /// Deserialize a value from the front of a buffer, returning the new value and popping used
    /// bytes from the buffer or an error.
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, DeserializeError>;
}

/// Trait for types which can be serialized for streams.
pub trait Serialize {
    /// Serialize `self` into big endian bytes.
    fn serialize(&self) -> Vec<u8>;
}

impl<'m> Serialize for StreamObject<'m> {
    fn serialize(&self) -> Vec<u8> {
        match self {
            StreamObject::Declaration(declaration) => {
                let mut buf = vec![StreamObjectTag::Declaration as u8];
                buf.append(&mut declaration.serialize());
                buf
            }

            StreamObject::ValueUpdate(value_update) => {
                let mut buf = vec![StreamObjectTag::ValueUpdate as u8];
                buf.append(&mut value_update.serialize());
                buf
            }

            StreamObject::LogMessage(message) => {
                let mut buf = vec![StreamObjectTag::LogMessage as u8];
                buf.append(&mut message.serialize());
                buf
            }
        }
    }
}

impl Serialize for Declaration {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = match &self.dec {
            Dec::F32 => vec![DecTag::F32 as u8],
            Dec::F64 => vec![DecTag::F64 as u8],
            Dec::I16 => vec![DecTag::I16 as u8],
            Dec::I32 => vec![DecTag::I32 as u8],
            Dec::I64 => vec![DecTag::I64 as u8],
            Dec::U16 => vec![DecTag::U16 as u8],
            Dec::U32 => vec![DecTag::U32 as u8],
            Dec::U64 => vec![DecTag::U64 as u8],
            Dec::Enumeration(hash_map) => todo!(),
        };

        buf.append(&mut self.name.serialize());
        buf
    }
}

impl Deserialize for Declaration {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, DeserializeError> {
        let clipping = buf.look(1).ok_or(DeserializeError::UnexpectedEnd)?;
        let first = clipping.first().ok_or(DeserializeError::UnexpectedEnd)?;

        Ok(match DecTag::try_from(*first) {
            Ok(DecTag::F32) => Declaration {
                name: String::deserialize(buf)?,
                dec: Dec::F32,
            },

            Ok(DecTag::F64) => Declaration {
                name: String::deserialize(buf)?,
                dec: Dec::F64,
            },

            Ok(DecTag::I16) => Declaration {
                name: String::deserialize(buf)?,
                dec: Dec::I16,
            },

            Ok(DecTag::I32) => Declaration {
                name: String::deserialize(buf)?,
                dec: Dec::I32,
            },

            Ok(DecTag::I64) => Declaration {
                name: String::deserialize(buf)?,
                dec: Dec::I64,
            },

            Ok(DecTag::U16) => Declaration {
                name: String::deserialize(buf)?,
                dec: Dec::U16,
            },

            Ok(DecTag::U32) => Declaration {
                name: String::deserialize(buf)?,
                dec: Dec::U32,
            },

            Ok(DecTag::U64) => Declaration {
                name: String::deserialize(buf)?,
                dec: Dec::U64,
            },

            Ok(DecTag::Enumeration) => Declaration {
                name: String::deserialize(buf)?,
                dec: unimplemented!(),
            },

            Err(_) => return Err(DeserializeError::Malformed),
        })
    }
}

// For deserializing `ValueUpdate`s use `deserialize_value_update` function.

impl Serialize for ValueUpdate {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.timestamp.serialize();
        buf.append(&mut self.dec_handle.serialize());
        buf.append(&mut self.value.serialize());
        buf
    }
}

impl Deserialize for MonoTime {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, DeserializeError> {
        Ok(MonoTime(u64::deserialize(buf)?))
    }
}

impl Serialize for MonoTime {
    fn serialize(&self) -> Vec<u8> {
        self.0.serialize()
    }
}

impl Deserialize for DecHandle {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, DeserializeError> {
        Ok(DecHandle(u32::deserialize(buf)?))
    }
}

impl Serialize for DecHandle {
    fn serialize(&self) -> Vec<u8> {
        self.0.serialize()
    }
}

impl Serialize for Value {
    fn serialize(&self) -> Vec<u8> {
        match self {
            Value::F32(v) => v.serialize(),
            Value::F64(v) => v.serialize(),
            Value::I16(v) => v.serialize(),
            Value::I32(v) => v.serialize(),
            Value::I64(v) => v.serialize(),
            Value::U16(v) => v.serialize(),
            Value::U32(v) => v.serialize(),
            Value::U64(v) => v.serialize(),
            Value::Enumeration(v) => v.serialize(),
        }
    }
}

// "Lists" should be serialized as a 32 bit unsigned length followed by that many elements.

impl Serialize for &str {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = (self.len() as u32).serialize();
        buf.append(&mut self.as_bytes().to_vec());
        buf
    }
}

impl Deserialize for String {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, DeserializeError> {
        let len_bytes = buf
            .look(size_of::<u32>())
            .ok_or(DeserializeError::UnexpectedEnd)?;
        let len = u32::from_be_bytes(*len_bytes.as_array().unwrap());
        let utf8_bytes = buf.look(len as _).ok_or(DeserializeError::UnexpectedEnd)?;
        Ok(String::from_utf8_lossy_owned(utf8_bytes))
    }
}

impl Serialize for String {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = (self.len() as u32).serialize();
        buf.append(&mut self.to_owned().into_bytes());
        buf
    }
}

macro_rules! impl_deserialize_primitive {
    ($prim:ty) => {
        impl Deserialize for $prim {
            fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, DeserializeError> {
                if buf.len() < std::mem::size_of::<$prim>() {
                    return Err(DeserializeError::UnexpectedEnd);
                }

                let subslice = buf
                    .look(std::mem::size_of::<$prim>())
                    .ok_or(DeserializeError::UnexpectedEnd)?;

                let val = <$prim>::from_be_bytes(*subslice.as_array().unwrap());

                Ok(val)
            }
        }
    };
}

macro_rules! impl_serialize_primitive {
    ($prim:ty) => {
        impl Serialize for $prim {
            fn serialize(&self) -> Vec<u8> {
                self.to_be_bytes().to_vec()
            }
        }
    };
}

impl_deserialize_primitive!(f32);
impl_deserialize_primitive!(f64);

impl_deserialize_primitive!(u16);
impl_deserialize_primitive!(u32);
impl_deserialize_primitive!(u64);

impl_deserialize_primitive!(i16);
impl_deserialize_primitive!(i32);
impl_deserialize_primitive!(i64);

impl_serialize_primitive!(f32);
impl_serialize_primitive!(f64);

impl_serialize_primitive!(u16);
impl_serialize_primitive!(u32);
impl_serialize_primitive!(u64);

impl_serialize_primitive!(i16);
impl_serialize_primitive!(i32);
impl_serialize_primitive!(i64);

/// Errors which may occur while deserializing [`StreamObject`]s. These are largely mundane and/or
/// non-critical errors, and should be handled rather gracefully.
///
/// [`StreamObject`]: StreamObject
#[derive(Debug)]
pub enum DeserializeError {
    /// Bad data. This will poison all further data so the interaction should be restarted at this
    /// point.
    Malformed,

    /// A variant was well formed but not previously declared, variant index included here.
    UndeclaredVariant(i32),

    /// A [`DecHandle`] which was recieved had not previously been declared.
    ///
    /// [`DecHandle`]: DecHandle
    UndeclaredFormat(DecHandle),

    /// Premature end to data, can likely retry once we get more.
    UnexpectedEnd,

    RemapError(RemapError),

    IOError(io::Error),
}

impl Display for DeserializeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DeserializeError::Malformed => write!(f, "Malformed buffer in deserialization"),

            DeserializeError::UndeclaredVariant(i) => {
                write!(
                    f,
                    "Variant (index {i}) was well-formed but not previously declared"
                )
            }

            DeserializeError::UndeclaredFormat(handle) => {
                write!(f, "Got an undeclared dec handle ({:?})", handle)
            }

            DeserializeError::UnexpectedEnd => write!(
                f,
                "Buffer came to an unexpected end while data was still needed"
            ),

            DeserializeError::RemapError(remap_error) => write!(f, "Remap Error: {remap_error}"),

            DeserializeError::IOError(io_err) => write!(f, "I/O Error: {io_err}"),
        }
    }
}

impl From<io::Error> for DeserializeError {
    fn from(value: io::Error) -> Self {
        DeserializeError::IOError(value)
    }
}

impl From<RemapError> for DeserializeError {
    fn from(value: RemapError) -> Self {
        DeserializeError::RemapError(value)
    }
}

impl Error for DeserializeError {}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, RwLock};

    use crate::{
        log::{self, Target},
        stream::{self, Stream, StreamEvent},
    };

    #[test]
    fn value_reproduction() {
        let stream: Vec<u8> = Vec::new();
        let mut tx = Stream::new(stream);

        let dec_handle = tx
            .declare("My Float".to_string(), stream::Dec::F32)
            .unwrap();

        let value_set = stream::Value::F32(12.3);
        tx.update(dec_handle, value_set.clone()).unwrap();

        let stream = tx.stream;
        let mut rx = Stream::new(stream.as_slice());

        if let Some(stream::StreamEvent::ValueDeclared(name, handle)) =
            dbg!(rx.next_event().unwrap())
        {
            assert_eq!("My Float", &name);

            if let Some(stream::StreamEvent::ValueUpdated(value_update)) =
                dbg!(rx.next_event().unwrap())
            {
                assert_eq!(handle, value_update.dec_handle);
                assert_eq!(value_set, value_update.value);
            } else {
                panic!("Second event did not match")
            }
        } else {
            panic!("First event did not match")
        }
    }

    #[test]
    fn log_target() {
        let stream: Vec<u8> = Vec::new();
        let tx = Arc::new(RwLock::new(Stream::new(stream)));
        let message = log::Message::stamp_now(log::Severity::Info, "STREAM", "Hello! uwu").unwrap();

        tx.log(&message).unwrap();

        let write = tx.write().unwrap();
        let mut rx = Stream::new(write.stream.as_slice());

        if let Some(StreamEvent::MessageLogged(recreated)) = rx.next_event().unwrap() {
            assert_eq!(message, recreated);
        } else {
            panic!("Did not match log message")
        }
    }
}
