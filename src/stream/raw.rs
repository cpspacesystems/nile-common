//! Streaming between two devices or processes over some full duplex medium of sequential bytes (a
//! file, socket, pipe, etc). Made specifically for updating a set of values, which may be declared
//! dynamically, but commands and events could easily be made to work using enumerations.

use crate::{
    buffer_queue::BufferQueue,
    log,
    remap::{Remap, RemapError},
    stream::{
        rw_tracking::{ByteQuantity, ByteRate, RWTrack},
        serial::{Deserialize, SerialError, Serialize},
    },
    time::MonoTime,
};
use std::{
    collections::HashMap,
    error::Error,
    fmt::Display,
    io::{self, Read, Write},
    sync::{Arc, RwLock},
};

const TAG: &'static str = "Stream Raw";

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

    pending: u16,
    max_pending: Option<u16>,

    not_acknowledged: u16,
}

/// [`Stream`] wrapped in sync structures.
///
/// [`Stream`]: Stream
pub type SyncStream<T> = Arc<RwLock<Stream<T>>>;

/// Data captured and deserialized over a [`Stream`] after being processed by the [`Stream`]
/// iteself. A number of stream events are up to the consumer to decide what to do with. See
/// individual variant doc comments for more info on what to do with certain events.
///
/// [`Stream`]: Stream
#[derive(Debug, Clone)]
pub enum StreamEvent<'m> {
    /// A new value has been declared, it is not populated yet but its format is attainable via the
    /// [`DecHandle`] (using the [`Stream::lookup`]) and its name is given here.
    ///
    /// [`DecHandle`]: DecHandle
    /// [`Stream::lookup`]: Stream::lookup
    ValueDeclared(String, DecHandle),

    /// A value has been "undeclared", this should represent the intention to not update that value
    /// anymore, though its probably advisable to classify updating an undeclared value as a mundane
    /// error or warning rather than rely on it as a base assumption.
    ///
    /// What to do in response to an undeclaration is implementation dependant, but the [`Stream`]
    /// will remove the value from its internal map, so it will not be retreivable anymore.
    ValueUndeclared(DecHandle),

    /// A [`Value`] has been updated. This will likely be among the more frequent events.
    ///
    /// [`Value`]: Value
    ValueUpdated(ValueUpdate),

    /// A log message has been sent here. This is likely a frequent event.
    MessageLogged(log::Message<'m>),

    /// The meaning and response to this event is mostly up to implementation, the typical use case
    /// would be that a "client" send a timestamp from [`MonoTime::now`] to a "server", which
    /// responds with the same timestamp verbatim. From this the client can derive delays over the
    /// connection.
    ///
    /// If using [`server::StreamServer`] and [`client::StreamClient`] then this behavior is
    /// implemented there, otherwise the definitions of the roles of "server" and "client" is
    /// implementation dependant, and would be perfectly fine being switched dynamically on some
    /// trigger for a more even and peer-to-peer style setup.
    ///
    /// [`MonoTime::now`]: MonoTime::now
    /// [`server::StreamServer`]: crate::stream::server::StreamServer
    /// [`client::StreamClient`]: crate::stream::client::StreamClient
    Ping(MonoTime),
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

            pending: 0,
            max_pending: None,

            not_acknowledged: 0,
        }
    }

    /// Create a new [`Stream`] with the maximum pending stream object quantity given. The
    /// [`Stream`] will not send new top level objects if the pending number of objects is at or
    /// above this quantity.
    ///
    /// [`Stream`]: Stream
    pub fn with_max_pending(self, max_pending: Option<u16>) -> Self {
        Self {
            max_pending,
            ..self
        }
    }

    /// True if the [`Stream`] is waiting for the peer to acknowledge prior stream objects.
    ///
    /// [`Stream`]: Stream
    pub fn waiting_for_ack(&self) -> bool {
        match self.max_pending {
            Some(max) => self.pending >= max,
            None => false,
        }
    }

    /// Lookup the format [`Dec`] of a given [`DecHandle`].
    ///
    /// [`Dec`]: Dec
    /// [`DecHandle`]: DecHandle
    pub fn lookup(&self, dec_handle: DecHandle) -> Option<&Dec> {
        self.dec_map.get(dec_handle)
    }

    /// Update the internal record of declarations and create a [`StreamObject`] which represents
    /// the declaration, and a handle to it inside this [`Stream`].
    ///
    /// [`Stream`]: Stream
    /// [`StreamObject`]: StreamObject
    pub(crate) fn make_declare(
        &mut self,
        name: String,
        format: Dec,
    ) -> Result<(StreamObject<'static>, DecHandle), StreamError> {
        let now = MonoTime::now()?;

        let declaration = Declaration {
            timestamp: now,
            name,
            dec: format,
        };

        let dec_handle = self.dec_map.add(declaration.clone())?;
        Ok((StreamObject::Declaration(declaration), dec_handle))
    }

    /// Remove the given [`DecHandle`] from the [`Stream`]'s map and create a new [`StreamObject`]
    /// which would tell receivers to do the same.
    ///
    /// [`DecHandle`]: DecHandle
    /// [`Stream`]: Stream
    /// [`StreamObject`]: StreamObject
    pub(crate) fn make_undeclare(
        &mut self,
        dec_handle: DecHandle,
    ) -> Result<StreamObject<'static>, StreamError> {
        self.dec_map.remove(dec_handle);
        Ok(StreamObject::Undeclaration(dec_handle))
    }

    /// Make a [`StreamObject`] representing and update to the given value.
    ///
    /// [`StreamObject`]: StreamObject
    pub(crate) fn make_update(
        &mut self,
        dec_handle: DecHandle,
        value: Value,
    ) -> Result<StreamObject<'static>, StreamError> {
        #[cfg(debug_assertions)]
        {
            if let Some(dec) = self.dec_map.get(dec_handle) {
                if !does_psuedo_type_check(&value, dec) {
                    error!(TAG, "Type check failed!");
                    error!(TAG, "\tType:  {:#?}", dec);
                    error!(TAG, "\tValue: {:#?}", value);
                }
            } else {
                error!(TAG, "No dec for handle {}!", dec_handle);
            }
        }

        Ok(StreamObject::ValueUpdate(ValueUpdate {
            timestamp: MonoTime::now()?,
            dec_handle,
            value,
        }))
    }
}

/// "Type-check" a [`Value`] against a given [`Dec`] (type/format).
///
/// [`Value`]: Value
/// [`Dec`]: Dec
#[cfg(debug_assertions)]
fn does_psuedo_type_check(value: &Value, dec: &Dec) -> bool {
    match (value, dec) {
        (Value::F32(_), Dec::F32) => true,
        (Value::F64(_), Dec::F64) => true,
        (Value::I16(_), Dec::I16) => true,
        (Value::I32(_), Dec::I32) => true,
        (Value::I64(_), Dec::I64) => true,
        (Value::U16(_), Dec::U16) => true,
        (Value::U32(_), Dec::U32) => true,
        (Value::U64(_), Dec::U64) => true,

        (Value::Enumeration(i), Dec::Enumeration(map)) => map.contains_key(i),

        (Value::Record(field_vals), Dec::Record(fields)) => {
            field_vals.len() == fields.len()
                && field_vals
                    .iter()
                    .zip(fields.iter())
                    .all(|(v, t)| does_psuedo_type_check(v, &t.1))
        }

        (Value::ADT(idx, val), Dec::ADT(variants)) => match variants.get(idx) {
            Some(inner_dec) => does_psuedo_type_check(val, &inner_dec.dec),
            None => false,
        },

        (Value::Group(vals), Dec::Group(decs)) => {
            vals.len() == decs.len()
                && vals
                    .iter()
                    .zip(decs.iter())
                    .all(|(v, t)| does_psuedo_type_check(v, &t.1))
        }

        _ => false,
    }
}

impl<R> Stream<R>
where
    R: Read,
{
    /// Deserialize the next event off the [`Stream`]. This function will receive new bytes when
    /// needed and deserialize [`StreamEvent`]s from them.
    ///
    /// Errors are never mundane, if ever there are not enough bytes to deserialize an event this
    /// function will return [`None`], all [`Err`] variants should be treated as critical/fatal
    /// errors.
    ///
    /// [`Stream`]: Stream
    /// [`StreamEvent`]: StreamEvent
    /// [`None`]: Option::None
    /// [`Err`]: Result::Err
    pub fn next_event(&mut self) -> Result<Option<StreamEvent<'static>>, StreamError> {
        if self.buffer.len() == 0 {
            self.recv()?;

            if self.buffer.len() == 0 {
                return Ok(None);
            }
        }

        match self.deserialize_event() {
            Ok(None) => {
                self.recv()?;
                self.deserialize_event()
            }

            event => event,
        }
    }

    pub fn deserialize_event(&mut self) -> Result<Option<StreamEvent<'static>>, StreamError> {
        match deserialize_stream_object(&self.dec_map, &mut self.buffer) {
            // Handle the singular "mundane" error and turn it into a non-error return value,
            // rolling back the buffer so that the next event will be parsed from the same position
            Err(StreamError::UnexpectedEnd) => {
                self.buffer.undo();
                Ok(None)
            }

            Err(err) => Err(err),

            Ok(object) => Ok({
                self.buffer.clip();

                match object {
                    StreamObject::Declaration(declaration) => Some(StreamEvent::ValueDeclared(
                        declaration.name.clone(),
                        self.dec_map.add(declaration)?,
                    )),

                    StreamObject::Undeclaration(dec_handle) => {
                        self.dec_map.remove(dec_handle);
                        Some(StreamEvent::ValueUndeclared(dec_handle))
                    }

                    StreamObject::ValueUpdate(value_update) => {
                        Some(StreamEvent::ValueUpdated(value_update))
                    }

                    StreamObject::Acknowledge => {
                        self.pending -= 1;
                        None
                    }

                    StreamObject::LogMessage(message) => Some(StreamEvent::MessageLogged(message)),

                    StreamObject::Ping(mt) => Some(StreamEvent::Ping(mt)),
                }
            }),
        }
    }

    /// Size of chunks received over the stream.
    const STREAM_READ_LEN: usize = 512;

    /// Receive bytes over the stream and append them to the buffer.
    pub fn recv(&mut self) -> io::Result<()> {
        let mut buf = vec![0u8; Self::STREAM_READ_LEN];

        let len = match self.stream.read(&mut buf) {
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
    pub fn declare(&mut self, name: String, format: Dec) -> Result<DecHandle, StreamError> {
        let (object, dec_handle) = self.make_declare(name, format)?;
        self.send_object(&object)?;
        Ok(dec_handle)
    }

    /// Undeclare the given [`DecHandle`]. This removes that handle from this [`Stream`]'s mapping
    /// and tells any receivers to also remove it.
    ///
    /// [`DecHandle`]: DecHandle
    /// [`Stream`]: Stream
    pub fn undeclare(&mut self, dec_handle: DecHandle) -> Result<(), StreamError> {
        let object = self.make_undeclare(dec_handle)?;
        self.send_object(&object)
    }

    /// Update a [`Value`]. The resulting update will be stamped with the present time. This
    /// function will _not_ check that the given [`Value`] matches its declared format, that is the
    /// caller's responsibility. Use the [`DecHandle`] returned by [`Stream::declare`] to update
    /// that declaration's [`Value`].
    ///
    /// [`DecHandle`]: DecHandle
    /// [`Value`]: Value
    /// [`Stream::update`]: Stream::update
    pub fn update(&mut self, dec_handle: DecHandle, value: Value) -> Result<(), StreamError> {
        let value_update = self.make_update(dec_handle, value)?;
        self.send_object(&value_update)
    }

    /// Send a raw [`StreamObject`]. Note that this does not update any internal record or state for
    /// the [`Stream`], so use carefully.
    ///
    /// [`Stream`]: Stream
    /// [`StreamObject`]: StreamObject
    pub(crate) fn send_object(&mut self, object: &StreamObject) -> Result<(), StreamError> {
        if self.waiting_for_ack() {
            return Err(StreamError::ReachedMaxPending);
        }

        if self.not_acknowledged > 0 {
            self.not_acknowledged -= 1;
            self.send_object(&StreamObject::Acknowledge)?;
        }

        let buf = object.serialize();
        self.stream.write_all(&buf)?;
        self.stream.flush()?;
        Ok(())
    }
}

impl<const N: usize, T> Stream<RWTrack<N, T>> {
    /// Gets the total number of bytes read.
    pub fn read_total(&self) -> ByteQuantity {
        self.stream.read_total()
    }

    /// Gets the rate of reads.
    pub fn read_rate(&self) -> ByteRate {
        self.stream.read_rate()
    }

    /// Gets the total number of bytes write.
    pub fn write_total(&self) -> ByteQuantity {
        self.stream.write_total()
    }

    /// Gets the rate of writes.
    pub fn write_rate(&self) -> ByteRate {
        self.stream.write_rate()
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
    #[inline]
    fn add(&mut self, dec: Declaration) -> Result<DecHandle, RemapError> {
        let remap_key = self.0.insert(&dec.name, dec.dec)?;
        Ok(DecHandle(remap_key))
    }

    /// Remove an entry if it exists.
    #[inline]
    fn remove(&mut self, DecHandle(remap_key): DecHandle) {
        self.0.remove(&remap_key);
    }

    /// Get a [`Dec`] data format via the [`DecHandle`] returned when adding a new [`Declaration`].
    ///
    /// [`Dec`]: Dec
    /// [`DecHandl`]: DecHandle
    /// [`Declaration`]: Declaration
    #[inline]
    fn get(&self, DecHandle(remap_key): DecHandle) -> Option<&Dec> {
        self.0.get(&remap_key)
    }
}

/// The highest level object over a stream, all things sent over a stream can be represented as a
/// variant of this type. For info on the individual variations here see their corrosponding
/// [`StreamEvent`].
///
/// [`StreamEvent`]: StreamEvent
#[derive(Debug, Clone)]
pub(crate) enum StreamObject<'m> {
    Declaration(Declaration),
    Undeclaration(DecHandle),
    ValueUpdate(ValueUpdate),
    LogMessage(log::Message<'m>),
    Acknowledge,
    Ping(MonoTime),
}

/// Tag for determining variant of a [`StreamObject`].
///
/// [`StreamObject`]: StreamObject
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum StreamObjectTag {
    Declaration = b'D',
    Undeclaration = b'U',
    ValueUpdate = b'V',
    LogMessage = b'L',
    Acknowledge = b'A',
    Ping = b'P',
}

impl TryFrom<u8> for StreamObjectTag {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        use StreamObjectTag::*;

        Ok(match value {
            value if value == Declaration as _ => Declaration,
            value if value == Undeclaration as _ => Undeclaration,
            value if value == ValueUpdate as _ => ValueUpdate,
            value if value == LogMessage as _ => LogMessage,
            value if value == Ping as _ => Ping,
            _ => return Err(()),
        })
    }
}

/// A declaration of the name and format of [`Value`]s to come.
///
/// [`Value`]: Value
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Declaration {
    timestamp: MonoTime,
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
    Record(Vec<(String, Dec)>),
    ADT(HashMap<i32, Declaration>),

    Group(Vec<(String, Dec)>),
}

/// Tags for [`Dec`]s to determine the variant in serialized format.
///
/// [`Dec`]: Dec
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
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
    Record = b'r',
    ADT = b'a',

    Group = b'g',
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
            value if value == Record as _ => Record,
            value if value == ADT as _ => ADT,

            value if value == Group as _ => Group,

            _ => return Err(()),
        })
    }
}

/// An update to a [`Value`] which we store. This update is tagged with a handle to the declaration
/// of the format of that [`Value`] (which is a [`Dec`]), as well as a timestamp.
///
/// [`Value`]: Value
/// [`Dec`]: Dec
#[derive(Debug, Clone)]
pub struct ValueUpdate {
    pub timestamp: MonoTime,
    pub dec_handle: DecHandle,
    pub value: Value,
}

/// Handle for [`Dec`]s in a [`Stream`].
///
/// [`Dec`]: Dec
/// [`Stream`]: Stream
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone, Copy, Hash)]
pub struct DecHandle(u32);

impl Display for DecHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // write!(f, "{:#08X}", self.0)
        write!(f, "{}", self.0)
    }
}

/// Pre-serialize values over a stream, this type can be serialized freely and is the base
/// representation of values (not declarations thereof).
#[derive(Debug, PartialEq, Clone)]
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
    Record(Vec<Value>),
    ADT(i32, Box<Value>),

    Group(Vec<Value>),
}

/// Deserialize a [`StreamObject`], this function determines what kind of [`StreamObject`] it is,
/// unlike the functions which can be used to deserialize its individual variants.
///
/// [`StreamObject`]: StreamObject
fn deserialize_stream_object(
    decs: &DecMap,
    buf: &mut BufferQueue<u8>,
) -> Result<StreamObject<'static>, StreamError> {
    let clipping = buf.look(1).ok_or(StreamError::UnexpectedEnd)?;
    let first = clipping.first().ok_or(StreamError::UnexpectedEnd)?;

    match StreamObjectTag::try_from(*first) {
        Ok(StreamObjectTag::Declaration) => {
            let declaration = Declaration::deserialize(buf)?;
            Ok(StreamObject::Declaration(declaration))
        }

        Ok(StreamObjectTag::Undeclaration) => {
            let handle = DecHandle::deserialize(buf)?;
            Ok(StreamObject::Undeclaration(handle))
        }

        Ok(StreamObjectTag::ValueUpdate) => {
            deserialize_value_update(decs, buf).map(|vu| StreamObject::ValueUpdate(vu))
        }

        Ok(StreamObjectTag::LogMessage) => {
            let message = log::Message::deserialize(buf)?;
            Ok(StreamObject::LogMessage(message))
        }

        Ok(StreamObjectTag::Acknowledge) => Ok(StreamObject::Acknowledge),

        Ok(StreamObjectTag::Ping) => {
            let time = MonoTime::deserialize(buf)?;
            Ok(StreamObject::Ping(time))
        }

        Err(_) => Err(StreamError::Malformed),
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
) -> Result<ValueUpdate, StreamError> {
    let timestamp = MonoTime::deserialize(buf)?;
    let dec_handle = DecHandle::deserialize(buf)?;

    let dec = decs
        .get(dec_handle)
        .ok_or(StreamError::UndeclaredFormat(dec_handle))?;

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
fn deserialize_value<'b>(dec: &Dec, buf: &mut BufferQueue<u8>) -> Result<Value, StreamError> {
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
                Err(StreamError::UndeclaredVariant(i))
            }
        }

        Dec::Record(fields) => {
            let mut v = Vec::with_capacity(fields.len());

            for (_, f) in fields {
                let f_value = deserialize_value(f, buf)?;
                v.push(f_value);
            }

            Ok(Value::Record(v))
        }

        Dec::ADT(variants) => {
            let index = i32::deserialize(buf)?;
            let relevant_dec = match variants.get(&index) {
                Some(d) => d,
                None => return Err(StreamError::UndeclaredVariant(index as _)),
            };

            let inner = deserialize_value(&relevant_dec.dec, buf)?;
            Ok(Value::ADT(index, Box::new(inner)))
        }

        Dec::Group(members) => {
            let mut member_values = Vec::with_capacity(members.len());

            for (_name, dec) in members {
                member_values.push(deserialize_value(&dec, buf)?);
            }

            Ok(Value::Group(member_values))
        }
    }
}

impl<'m> Serialize for StreamObject<'m> {
    fn serialize(&self) -> Vec<u8> {
        match self {
            StreamObject::Declaration(declaration) => {
                let mut buf = vec![StreamObjectTag::Declaration as u8];
                buf.append(&mut declaration.serialize());
                buf
            }

            StreamObject::Undeclaration(dec_handle) => {
                let mut buf = vec![StreamObjectTag::Undeclaration as u8];
                buf.append(&mut dec_handle.serialize());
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

            StreamObject::Acknowledge => {
                vec![StreamObjectTag::Acknowledge as u8]
            }

            StreamObject::Ping(mt) => {
                let mut buf = vec![StreamObjectTag::Ping as u8];
                buf.append(&mut mt.serialize());
                buf
            }
        }
    }
}

impl Serialize for Declaration {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.timestamp.serialize();
        buf.append(&mut self.name.serialize());
        buf.append(&mut self.dec.serialize());
        buf
    }
}

impl Deserialize for Declaration {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        let timestamp = MonoTime::deserialize(buf)?;
        let name = String::deserialize(buf)?;
        let dec = Dec::deserialize(buf)?;

        Ok(Declaration {
            timestamp,
            name,
            dec,
        })
    }
}

impl Serialize for Dec {
    fn serialize(&self) -> Vec<u8> {
        match self {
            Dec::F32 => vec![DecTag::F32 as u8],
            Dec::F64 => vec![DecTag::F64 as u8],
            Dec::I16 => vec![DecTag::I16 as u8],
            Dec::I32 => vec![DecTag::I32 as u8],
            Dec::I64 => vec![DecTag::I64 as u8],
            Dec::U16 => vec![DecTag::U16 as u8],
            Dec::U32 => vec![DecTag::U32 as u8],
            Dec::U64 => vec![DecTag::U64 as u8],

            Dec::Enumeration(hash_map) => {
                let mut buf = vec![DecTag::Enumeration as u8];
                buf.append(&mut hash_map.serialize());
                buf
            }

            Dec::Record(fields) => {
                let mut buf = vec![DecTag::Record as u8];
                buf.append(&mut fields.serialize());
                buf
            }

            Dec::ADT(variants) => {
                let mut buf = vec![DecTag::ADT as u8];
                buf.append(&mut variants.serialize());
                buf
            }

            Dec::Group(members) => {
                let mut buf = vec![DecTag::Group as u8];
                buf.append(&mut members.serialize());
                buf
            }
        }
    }
}

impl Deserialize for Dec {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        let clipping = buf.look(1).ok_or(SerialError::UnexpectedEnd)?;
        let first = clipping.first().ok_or(SerialError::UnexpectedEnd)?;

        Ok(
            match DecTag::try_from(*first).map_err(|()| SerialError::Malformed)? {
                DecTag::F32 => Dec::F32,
                DecTag::F64 => Dec::F64,
                DecTag::I16 => Dec::I16,
                DecTag::I32 => Dec::I32,
                DecTag::I64 => Dec::I64,
                DecTag::U16 => Dec::U16,
                DecTag::U32 => Dec::U32,
                DecTag::U64 => Dec::U64,
                DecTag::Enumeration => Dec::Enumeration(HashMap::deserialize(buf)?),
                DecTag::Record => Dec::Record(Vec::deserialize(buf)?),
                DecTag::ADT => Dec::ADT(HashMap::deserialize(buf)?),
                DecTag::Group => Dec::Group(Vec::deserialize(buf)?),
            },
        )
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

impl Deserialize for DecHandle {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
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

            Value::Record(fields) => {
                let mut buf = Vec::new();

                for f in fields {
                    buf.append(&mut f.serialize());
                }

                buf
            }

            Value::ADT(i, v) => {
                let mut buf = i.serialize();
                buf.append(&mut v.serialize());
                buf
            }

            Value::Group(members) => {
                let mut buf = Vec::new();

                for m in members {
                    buf.append(&mut m.serialize());
                }

                buf
            }
        }
    }
}

/// Errors which may occur while deserializing [`StreamEvent`]s. These are largely mundane and/or
/// non-critical errors, and should be handled rather gracefully.
///
/// [`StreamEvent`]: StreamEvent
#[derive(Debug)]
pub enum StreamError {
    /// Bad data. This will poison all further data so the interaction should be restarted at this
    /// point.
    Malformed,

    /// A variant was well formed but not part of the relevant declaration, variant index included
    /// here.
    UndeclaredVariant(i32),

    /// A [`DecHandle`] which was recieved had not previously been declared.
    ///
    /// [`DecHandle`]: DecHandle
    UndeclaredFormat(DecHandle),

    /// Premature end to data, can likely retry once we get more.
    UnexpectedEnd,

    /// To many pending acknowledgements for top level objects, this error is recoverable if we keep
    /// polling for objects and retrying, since all we need is to wait for acknowledgement of those
    /// earlier stream objects.
    ReachedMaxPending,

    RemapError(RemapError),

    IOError(io::Error),
}

impl Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StreamError::Malformed => write!(f, "Malformed buffer in deserialization"),

            StreamError::UndeclaredVariant(i) => {
                write!(
                    f,
                    "Variant (index {i}) was well-formed but not previously declared"
                )
            }

            StreamError::UndeclaredFormat(handle) => {
                write!(f, "Got an undeclared dec handle ({:?})", handle)
            }

            StreamError::UnexpectedEnd => write!(
                f,
                "Buffer came to an unexpected end while data was still needed"
            ),

            StreamError::ReachedMaxPending => write!(
                f,
                "Maximum number of pending stream objects reached, should wait for acknowledgements"
            ),

            StreamError::RemapError(remap_error) => write!(f, "Remap Error: {remap_error}"),

            StreamError::IOError(io_err) => write!(f, "I/O Error: {io_err}"),
        }
    }
}

impl From<io::Error> for StreamError {
    fn from(value: io::Error) -> Self {
        StreamError::IOError(value)
    }
}

impl From<RemapError> for StreamError {
    fn from(value: RemapError) -> Self {
        StreamError::RemapError(value)
    }
}

impl From<SerialError> for StreamError {
    fn from(value: SerialError) -> Self {
        match value {
            SerialError::UnexpectedEnd => StreamError::UnexpectedEnd,
            SerialError::Malformed => StreamError::Malformed,
        }
    }
}

impl Error for StreamError {}

#[cfg(test)]
mod tests {
    use crate::{
        log::{self, Target},
        stream::raw::{self, Dec, Declaration, Stream, StreamEvent, Value},
        time::MonoTime,
    };
    use std::{
        collections::HashMap,
        sync::{Arc, RwLock},
    };

    #[test]
    fn basic_value_reproduction() {
        let stream: Vec<u8> = Vec::new();
        let mut tx = Stream::new(stream);

        let dec_handle = tx.declare("My Float".to_string(), Dec::F32).unwrap();

        let value_set = Value::F32(12.3);
        tx.update(dec_handle, value_set.clone()).unwrap();

        let stream = tx.stream;
        let mut rx = Stream::new(stream.as_slice());

        if let Some(StreamEvent::ValueDeclared(name, handle)) = rx.next_event().unwrap() {
            assert_eq!("My Float", &name);

            if let Some(StreamEvent::ValueUpdated(value_update)) = rx.next_event().unwrap() {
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

    #[test]
    fn enumerations() {
        let stream: Vec<u8> = Vec::new();
        let mut tx = Stream::new(stream);

        let variants = HashMap::from([
            (-1, "NegativeOne".to_string()),
            (0, "Zero".to_string()),
            (1, "One".to_string()),
            (2, "Two".to_string()),
        ]);

        let dec_handle = tx
            .declare("My Enum".to_string(), Dec::Enumeration(variants))
            .unwrap();

        let value_set_0 = Value::Enumeration(-1);
        tx.update(dec_handle, value_set_0.clone()).unwrap();

        let value_set_1 = Value::Enumeration(2);
        tx.update(dec_handle, value_set_1.clone()).unwrap();

        let stream = tx.stream;
        let mut rx = Stream::new(stream.as_slice());

        let handle = match rx.next_event().unwrap().unwrap() {
            StreamEvent::ValueDeclared(name, handle) => {
                assert_eq!("My Enum", name);
                handle
            }

            _ => panic!("Declaration not received"),
        };

        if let StreamEvent::ValueUpdated(vu) = rx.next_event().unwrap().unwrap() {
            assert_eq!(handle, vu.dec_handle);
            assert_eq!(value_set_0, vu.value);
        } else {
            panic!("Update not received");
        }

        if let StreamEvent::ValueUpdated(vu) = rx.next_event().unwrap().unwrap() {
            assert_eq!(handle, vu.dec_handle);
            assert_eq!(value_set_1, vu.value);
        } else {
            panic!("Update not received");
        }

        assert!(rx.next_event().unwrap().is_none());
    }

    #[test]
    fn records() {
        let stream: Vec<u8> = Vec::new();
        let mut tx = Stream::new(stream);

        let fields = vec![("x".to_string(), Dec::F32), ("y".to_string(), Dec::F32)];
        let dec_handle = tx
            .declare("My Record".to_string(), Dec::Record(fields))
            .unwrap();

        let value_0 = Value::Record(vec![Value::F32(1.0), Value::F32(-1.0)]);
        tx.update(dec_handle, value_0.clone()).unwrap();

        let value_1 = Value::Record(vec![Value::F32(3.0), Value::F32(-1.5)]);
        tx.update(dec_handle, value_1.clone()).unwrap();

        let stream = tx.stream.as_slice();
        let mut rx = Stream::new(stream);

        let handle = match rx.next_event().unwrap().unwrap() {
            StreamEvent::ValueDeclared(name, handle) => {
                assert_eq!("My Record", name);
                handle
            }

            _ => panic!("Declaration not received"),
        };

        if let StreamEvent::ValueUpdated(vu) = rx.next_event().unwrap().unwrap() {
            assert_eq!(handle, vu.dec_handle);
            assert_eq!(value_0, vu.value);
        } else {
            panic!("Update not received");
        }

        if let StreamEvent::ValueUpdated(vu) = rx.next_event().unwrap().unwrap() {
            assert_eq!(handle, vu.dec_handle);
            assert_eq!(value_1, vu.value);
        } else {
            panic!("Update not received");
        }

        assert!(rx.next_event().unwrap().is_none());
    }

    #[test]
    fn adts() {
        let stream = Vec::new();
        let mut tx = Stream::new(stream);

        let variants = HashMap::from([
            (
                0,
                Declaration {
                    timestamp: MonoTime::now().unwrap(),
                    name: "One".to_string(),
                    dec: Dec::F64,
                },
            ),
            (
                -1,
                Declaration {
                    timestamp: MonoTime::now().unwrap(),
                    name: "Two".to_string(),
                    dec: Dec::Record(vec![
                        ("x".to_string(), Dec::U16),
                        ("y".to_string(), Dec::U16),
                    ]),
                },
            ),
        ]);

        let dec_handle = tx
            .declare("My ADT".to_string(), raw::Dec::ADT(variants))
            .unwrap();

        let value_0 = Value::ADT(
            -1,
            Box::new(Value::Record(vec![Value::U16(1), Value::U16(9283)])),
        );

        tx.update(dec_handle, value_0.clone()).unwrap();

        let value_1 = Value::ADT(0, Box::new(Value::F64(3.1415)));

        tx.update(dec_handle, value_1.clone()).unwrap();

        let mut rx = Stream::new(tx.stream.as_slice());

        let handle = match rx.next_event().unwrap().unwrap() {
            StreamEvent::ValueDeclared(name, handle) => {
                assert_eq!("My ADT", name);
                handle
            }

            _ => panic!("Declaration not received"),
        };

        if let StreamEvent::ValueUpdated(vu) = rx.next_event().unwrap().unwrap() {
            assert_eq!(handle, vu.dec_handle);
            assert_eq!(value_0, vu.value);
        } else {
            panic!("Update not received");
        }

        if let StreamEvent::ValueUpdated(vu) = rx.next_event().unwrap().unwrap() {
            assert_eq!(handle, vu.dec_handle);
            assert_eq!(value_1, vu.value);
        } else {
            panic!("Update not received");
        }

        assert!(rx.next_event().unwrap().is_none());
    }

    #[test]
    fn groups() {
        let stream: Vec<u8> = Vec::new();
        let mut tx = Stream::new(stream);

        let group = vec![
            ("float".to_string(), Dec::F32),
            ("index".to_string(), Dec::U16),
            (
                "rec".to_string(),
                Dec::Record(vec![
                    ("a".to_string(), Dec::I16),
                    ("b".to_string(), Dec::I32),
                ]),
            ),
        ];

        let dec_handle = tx
            .declare("My Group".to_string(), Dec::Group(group))
            .unwrap();

        let value_0 = Value::Group(vec![
            Value::F32(1.0),
            Value::U16(123),
            Value::Record(vec![Value::I16(-12), Value::I32(-1234)]),
        ]);

        let value_1 = Value::Group(vec![
            Value::F32(-1238.22),
            Value::U16(3),
            Value::Record(vec![Value::I16(12), Value::I32(1234)]),
        ]);

        tx.update(dec_handle, value_0.clone()).unwrap();
        tx.update(dec_handle, value_1.clone()).unwrap();

        let mut rx = Stream::new(tx.stream.as_slice());

        let handle = match rx.next_event().unwrap().unwrap() {
            StreamEvent::ValueDeclared(name, handle) => {
                assert_eq!("My Group", name);
                handle
            }

            _ => panic!("Declaration not received"),
        };

        if let StreamEvent::ValueUpdated(vu) = rx.next_event().unwrap().unwrap() {
            assert_eq!(handle, vu.dec_handle);
            assert_eq!(value_0, vu.value);
        } else {
            panic!("Update not received");
        }

        if let StreamEvent::ValueUpdated(vu) = rx.next_event().unwrap().unwrap() {
            assert_eq!(handle, vu.dec_handle);
            assert_eq!(value_1, vu.value);
        } else {
            panic!("Update not received");
        }

        assert!(rx.next_event().unwrap().is_none());
    }
}
