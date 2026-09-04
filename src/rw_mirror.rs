//! Mirroring for [`Read`]/[`Write`] instances intended mostly for recording a given [`Read`]
//! instance to a file for replay later. The format of these recordings is custom but documented in
//! this module.
//!
//! Use [`ReadMirror`] to record reads from a device and [`WriteMirror`] to mirror writes to a
//! device. If both capabilities are desireable they can be composed by having one wrap another.
//!
//! [`Read`]: Read
//! [`Write`]: Write
//! [`ReadMirror`]: ReadMirror
//! [`WriteMirror`]: WriteMirror

use crate::{
    buffer_queue::BufferQueue,
    stream::serial::{Deserialize, SerialError, Serialize},
    time,
};
use std::io::{self, Read, Write};

const TAG: &'static str = "Mirror";

/// Automatic mirroring of a device `T` to a mirror device `Mirror`, which will become a record of
/// all data read off of the `T` device. The `N` parameter is the number of bytes we keep in memory
/// before writing to the mirror device, set to zero for no buffering.
///
/// The serial format of recordings is a 64-bit unsigned nanosecond timestamp, followed by a 32-bit
/// unsigned length, followed by a number of bytes indicated by that length, repeated until the end
/// of the recording.
///
/// ```
/// | Timestamp: u64 | Length: u32 | buf[0]: u8 | buf[1]: u8 | ... | buf[length - 1]: u8 |
/// ```
pub struct ReadMirror<T, Mirror, const N: usize>
where
    Mirror: Write,
{
    dev: T,
    mirror: MirrorBuffer<Mirror, N>,
}

/// Automatic mirroring of a device `T` to a mirror device `Mirror`, which will become a record of
/// all data written to the `T` device. The recorded format as well as the `N` parameter is the same
/// as [`ReadMirror`], see the docs on [`ReadMirror`] for more info.
///
/// [`ReadMirror`]: ReadMirror
pub struct WriteMirror<T, Mirror, const N: usize>
where
    Mirror: Write,
{
    dev: T,
    mirror: MirrorBuffer<Mirror, N>,
}

/// A buffer of [`Reflection`]s which record up to a maximum size `N` and then flushes to the mirror
/// device. This struct also flushes to the device when dropped.
///
/// [`Reflection`]: Reflection
struct MirrorBuffer<T, const N: usize>
where
    T: Write,
{
    mirror: T,
    reflections: Vec<Reflection>,
}

/// A single read performed from the primary device.
struct Reflection {
    timestamp: time::MonoTime,
    data: Vec<u8>,
}

impl<T, const N: usize> MirrorBuffer<T, N>
where
    T: Write,
{
    /// Collect a read or write as a [`Reflection`], and record all [`Reflection`]s to the mirror
    /// device if exceeding our memory target.
    ///
    /// [`Reflection`]: Reflection
    fn reflect(&mut self, buf: Vec<u8>) -> io::Result<()> {
        let reflection = Reflection {
            timestamp: time::MonoTime::now()?,
            data: buf.to_vec(),
        };

        self.reflections.push(reflection);

        if self.reflections_serial_size() > N {
            self.record_reflections()?;
        }

        Ok(())
    }

    /// Write [`Reflection`]s in memory to the mirror device.
    ///
    /// [`Reflection`]: Reflection
    fn record_reflections(&mut self) -> io::Result<()> {
        let buf: Vec<u8> = self
            .reflections
            .iter()
            .flat_map(Reflection::serialize)
            .collect();
        self.reflections.clear();
        self.mirror.write_all(&buf)
    }

    /// Get the total size that all current [`Reflection`]s would take up when serialized.
    ///
    /// [`Reflection`]: Reflection
    fn reflections_serial_size(&self) -> usize {
        self.reflections.iter().map(Reflection::serial_size).sum()
    }
}

impl<T, Mirror, const N: usize> Read for ReadMirror<T, Mirror, N>
where
    Mirror: Write,
    T: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.dev.read(buf)?;
        self.mirror.reflect(buf.to_vec())?;
        Ok(n)
    }
}

impl<T, Mirror, const N: usize> Write for ReadMirror<T, Mirror, N>
where
    Mirror: Write,
    T: Write,
{
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.dev.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.dev.flush()
    }
}

impl<T, Mirror, const N: usize> Read for WriteMirror<T, Mirror, N>
where
    Mirror: Write,
    T: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.dev.read(buf)
    }
}

impl<T, Mirror, const N: usize> Write for WriteMirror<T, Mirror, N>
where
    Mirror: Write,
    T: Write,
{
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.mirror.reflect(buf.to_vec())?;
        self.dev.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.mirror.record_reflections()?;
        self.dev.flush()
    }
}

impl<T, const N: usize> Drop for MirrorBuffer<T, N>
where
    T: Write,
{
    fn drop(&mut self) {
        if let Err(e) = self.record_reflections() {
            error!(TAG, "Failed to save reflections while dropping: {e}");
        }

        if let Err(e) = self.mirror.flush() {
            error!(TAG, "Failed to flush mirror device while dropping: {e}");
        }
    }
}

impl Reflection {
    /// Get the size that this [`Reflection`] will take up once serialized, which is the number of
    /// reflected bytes plus some overhead for timestamps and lengths.
    ///
    /// [`Reflection`]: Reflection
    fn serial_size(&self) -> usize {
        size_of_val(&self.timestamp) + size_of::<u32>() + self.data.len()
    }
}

impl Serialize for Reflection {
    fn serialize(&self) -> Vec<u8> {
        let mut buf = self.timestamp.serialize();
        buf.append(&mut self.data.serialize());
        buf
    }
}

impl Deserialize for Reflection {
    fn deserialize(buf: &mut BufferQueue<u8>) -> Result<Self, SerialError> {
        Ok(Self {
            timestamp: time::MonoTime::deserialize(buf)?,
            data: Vec::deserialize(buf)?,
        })
    }
}
